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

/// The data files each commit to `dataset`'s object-native log after `after`
/// adds, oldest first: each file's partition values (empty when untagged) and
/// row count.
async fn object_native_added_files_after(
    store: &Arc<dyn object_store::ObjectStore>,
    dataset: &str,
    after: u64,
) -> Vec<Vec<(Vec<String>, i64)>> {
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
                        .into_iter()
                        .filter_map(|action| match action.kind {
                            Some(cayenne_metastore_actions::Kind::AddFiles(add)) => Some(add.files),
                            _ => None,
                        })
                        .flatten()
                        .map(|file| {
                            (
                                file.partition.map_or_else(Vec::new, |key| key.values),
                                file.rows,
                            )
                        })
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
    assert_a_durable_cdc_write_commits_its_position_with_its_data(false).await;
}

/// A partitioned table is one table on the object-native metastore, so a durable
/// CDC write whose rows fall in two partitions writes a file for each partition
/// and commits both files and the source position as one record.
#[tokio::test]
async fn an_object_native_partitioned_durable_cdc_write_commits_its_position_with_its_data() {
    assert_a_durable_cdc_write_commits_its_position_with_its_data(true).await;
}

async fn assert_a_durable_cdc_write_commits_its_position_with_its_data(partitioned: bool) {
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
    let mut builder = CayenneTableProviderBuilder::new(
        Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
        ctx.runtime_env(),
    )
    .with_object_store(cayenne::metadata::ObjectStoreConfig {
        url: url::Url::parse(&data_url).expect("data url"),
        store: Arc::clone(&store),
    });
    if partitioned {
        // Rows 1 and 2 fall in different partitions.
        builder =
            builder.with_partition_key(vec![cayenne::provider::partition_key::PartitionKeyField {
                name: "slot".to_string(),
                expression: "id % 2".to_string(),
                expr: col("id") % lit(2_i64),
            }]);
    }
    let table = Arc::new(
        builder
            .create(CreateTableOptions {
                table_name: "positions".into(),
                schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                primary_key: vec!["id".into()],
                on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec!["id".into()]))),
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config: if partitioned {
                    // No inline rows: the write splits its rows into a file per partition.
                    VortexConfig {
                        cdc_durability: CdcDurability::File,
                        deletion_mode: DeletionMode::Key,
                        compaction_background_interval_ms: 0,
                        inline_max_rows: 0,
                        inline_max_bytes: 0,
                        inline_max_buffer_bytes: 0,
                        ..VortexConfig::default()
                    }
                } else {
                    VortexConfig {
                        cdc_durability: CdcDurability::File,
                        deletion_mode: DeletionMode::Key,
                        compaction_background_interval_ms: 0,
                        ..VortexConfig::default()
                    }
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
    if partitioned {
        let files = object_native_added_files_after(&store, "positions", before).await;
        let position_record = records
            .iter()
            .position(|kinds| kinds.contains(&"AdvanceSourcePosition"))
            .expect("the record with the position");
        let mut added = files[position_record].clone();
        added.sort();
        assert_eq!(added.len(), 2, "one file per partition, files: {files:?}");
        assert_ne!(
            added[0].0, added[1].0,
            "the files' partitions, files: {files:?}"
        );
        assert!(
            added.iter().all(|(key, rows)| key.len() == 1 && *rows == 1),
            "each file is tagged and holds its partition's one row, files: {files:?}"
        );
        for (index, added) in files.iter().enumerate() {
            assert!(
                index == position_record || added.is_empty(),
                "no partition's rows commit without the position, files: {files:?}"
            );
        }
    }
    assert_eq!(
        catalog
            .get_table("positions")
            .await
            .expect("stored table")
            .vortex_config
            .partition_spec
            .is_some(),
        partitioned,
        "the stored table's partitioning"
    );
    let ids = SessionContext::new()
        .read_table(Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("read the table")
        .sort(vec![col("id").sort(true, false)])
        .expect("sort")
        .collect()
        .await
        .expect("scan the table");
    let ids: Vec<i64> = ids
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id column")
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(ids, vec![1, 2]);
    for (slot, expected) in [(0_i64, 2_i64), (1, 1)] {
        let rows = SessionContext::new()
            .read_table(Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("read the table")
            .filter((col("id") % lit(2_i64)).eq(lit(slot)))
            .expect("filter")
            .collect()
            .await
            .expect("scan one partition");
        let ids: Vec<i64> = rows
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id column")
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(ids, vec![expected], "rows with id % 2 = {slot}");
    }
}

/// The catalog's store: armed, it fails the next head write before it lands,
/// and every request after it until it is disarmed, as a state location that
/// stops answering as it refuses a commit.
#[derive(Debug)]
struct DropsHeadWrites {
    inner: Arc<dyn object_store::ObjectStore>,
    armed: std::sync::atomic::AtomicBool,
    tripped: std::sync::atomic::AtomicBool,
}

impl DropsHeadWrites {
    fn unanswered(&self) -> object_store::Result<()> {
        use std::sync::atomic::Ordering;
        if self.armed.load(Ordering::Acquire) && self.tripped.load(Ordering::Acquire) {
            return Err(object_store::Error::Generic {
                store: "DropsHeadWrites",
                source: "the state location does not answer".into(),
            });
        }
        Ok(())
    }
}

impl std::fmt::Display for DropsHeadWrites {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DropsHeadWrites")
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for DropsHeadWrites {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        use std::sync::atomic::Ordering;
        self.unanswered()?;
        if self.armed.load(Ordering::Acquire) && location.filename() == Some("head") {
            self.tripped.store(true, Ordering::Release);
            return Err(object_store::Error::Generic {
                store: "DropsHeadWrites",
                source: "the head write did not reach the state location".into(),
            });
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.unanswered()?;
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.unanswered()?;
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        match self.unanswered() {
            Ok(()) => self.inner.delete_stream(locations),
            Err(error) => futures::StreamExt::boxed(futures::stream::once(async { Err(error) })),
        }
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        match self.unanswered() {
            Ok(()) => self.inner.list(prefix),
            Err(error) => futures::StreamExt::boxed(futures::stream::once(async { Err(error) })),
        }
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.unanswered()?;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.unanswered()?;
        self.inner.copy_opts(from, to, options).await
    }
}

/// When, in a durable CDC write, another commit drops the rows the write
/// buffered.
#[derive(Clone, Copy, Debug)]
enum RowsLost {
    /// Before the write saves its source position. A commit made after it,
    /// outside the write, would publish the position if the write buffered it.
    BeforePosition,
    /// After it saves its position, before its acknowledgement point.
    AfterPosition,
}

/// A durable CDC write buffers its rows and its source position in one scope
/// and commits them as one record at its acknowledgement point. A commit to the
/// same table made meanwhile, outside that scope, publishes what the write
/// buffered with its own change; when that publish does not land, the catalog
/// reads its state back without it. The write must not then commit or buffer
/// its position without its rows, nor report its rows published, which would
/// acknowledge the source past rows the catalog lacks: the write fails, and the
/// catalog holds no position the rows it holds do not cover.
async fn assert_a_durable_cdc_write_whose_rows_another_commit_lost_saves_no_position(
    lost: RowsLost,
) {
    use arrow::{
        array::{ListArray, StructArray},
        buffer::OffsetBuffer,
    };
    use cayenne::metastore::object_native::{
        NativeCatalogConfig, ObjectNativeCatalog, new_dataset_folder,
    };
    use std::sync::atomic::Ordering;

    const POSITION_KEY: &str = "spice_sys_applied_lsn/positions";
    let ctx = SessionContext::new();
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let catalog_store = Arc::new(DropsHeadWrites {
        inner: Arc::clone(&store),
        armed: std::sync::atomic::AtomicBool::new(false),
        tripped: std::sync::atomic::AtomicBool::new(false),
    });
    let catalog = Arc::new(
        ObjectNativeCatalog::open_or_create_at_with_config(
            Arc::clone(&catalog_store) as Arc<dyn object_store::ObjectStore>,
            object_store::path::Path::from("state/cayenne/v1/catalog"),
            "s3://bucket/state/cayenne/v1",
            NativeCatalogConfig {
                // The catalog reads its state back soon after the location answers.
                retry_delay: Duration::from_millis(10),
                ..NativeCatalogConfig::default()
            },
        )
        .await
        .expect("object-native catalog"),
    );
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder("positions")
    );
    let object_store_config = cayenne::metadata::ObjectStoreConfig {
        url: url::Url::parse(&data_url).expect("data url"),
        store: Arc::clone(&store),
    };
    let table = Arc::new(
        CayenneTableProviderBuilder::new(
            Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
        )
        .with_object_store(object_store_config.clone())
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
    let sink = ChangeSink::new(backend, ctx.clone(), &Handle::current(), 2);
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

    // The position is saved once the write's rows are buffered and before its
    // record commits. Around that, another task, outside the write's scope,
    // commits to the same table while the location drops head writes, and the
    // catalog reads its state back; before the position, a further commit to
    // the table follows, which lands.
    let competing_catalog = Arc::clone(&catalog);
    let table_id = table.table_id().to_string();
    let competing_store = Arc::clone(&catalog_store);
    let position_catalog = Arc::clone(&catalog);
    let competing = Arc::new(std::sync::Mutex::new(None::<String>));
    let competing_result = Arc::clone(&competing);
    let position: runtime_acceleration::change_sink::PositionWrite = Box::pin(async move {
        let lose_the_rows = async {
            let catalog = Arc::clone(&competing_catalog);
            let table_id = table_id.clone();
            let store = Arc::clone(&competing_store);
            let outcome = tokio::spawn(async move {
                store.armed.store(true, Ordering::Release);
                let committed = catalog.clear_table_statistics(&table_id).await;
                store.armed.store(false, Ordering::Release);
                let read_back = tokio::time::timeout(Duration::from_secs(30), async {
                    while catalog.get_table("positions").await.is_err() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .is_ok();
                format!("{committed:?}; read back: {read_back}")
            })
            .await
            .expect("the competing commit's task");
            *competing_result
                .lock()
                .expect("the competing commit's result") = Some(outcome);
        };
        let saved = match lost {
            RowsLost::BeforePosition => {
                lose_the_rows.await;
                let saved = position_catalog
                    .set_sidecar_value(POSITION_KEY, Some(b"lsn 7".to_vec()))
                    .await;
                let catalog = Arc::clone(&competing_catalog);
                let table_id = table_id.clone();
                tokio::spawn(async move { catalog.clear_table_statistics(&table_id).await })
                    .await
                    .expect("the later commit's task")
                    .expect("a later commit to the table lands");
                saved
            }
            RowsLost::AfterPosition => {
                let saved = position_catalog
                    .set_sidecar_value(POSITION_KEY, Some(b"lsn 7".to_vec()))
                    .await;
                lose_the_rows.await;
                saved
            }
        };
        saved.map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)
    });
    let written = tokio::time::timeout(Duration::from_secs(60), async {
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
            .await?;
        receipt.published().await
    })
    .await
    .expect("the write finishes");
    let competing = competing
        .lock()
        .expect("the competing commit's result")
        .clone();
    assert!(
        catalog_store.tripped.load(Ordering::Acquire)
            && competing.as_deref().is_some_and(
                |outcome| outcome.starts_with("Err(") && outcome.ends_with("read back: true")
            ),
        "premise: the competing commit carried the write's rows and did not land, and the catalog read its state back (competing commit: {competing:?})"
    );

    let reopened = CayenneTableProviderBuilder::new(
        Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
        ctx.runtime_env(),
    )
    .with_object_store(object_store_config)
    .open("positions")
    .await
    .expect("reopen the table from its catalog");
    let plan = reopened
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("scan the reopened table");
    let ids: Vec<i64> = collect(plan, ctx.task_ctx())
        .await
        .expect("read the reopened table")
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .values()
                .to_vec()
        })
        .collect();
    let saved = catalog
        .sidecar_value(POSITION_KEY)
        .await
        .expect("read the saved position");
    // Expected rows and position come from what the test wrote, never from
    // the table.
    assert!(
        saved.is_none() || ids.len() == 2,
        "the catalog saved position {saved:?} for rows it lacks (reopened ids: {ids:?}; write: {written:?})"
    );
    assert_eq!(
        (saved, ids, written.is_err()),
        (None, Vec::new(), true),
        "the write fails, and the catalog holds neither its rows nor its position"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_durable_cdc_write_whose_rows_are_lost_before_its_position_saves_no_position() {
    assert_a_durable_cdc_write_whose_rows_another_commit_lost_saves_no_position(
        RowsLost::BeforePosition,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_durable_cdc_write_whose_rows_are_lost_after_its_position_saves_no_position() {
    assert_a_durable_cdc_write_whose_rows_another_commit_lost_saves_no_position(
        RowsLost::AfterPosition,
    )
    .await;
}

/// A change batch committed in one record with its source position holds its
/// table's write until that record has committed and the batch's rows are
/// published, which its finalizer does after the batch is staged: a table
/// opened over this one's pins by a reload waits for the finalizer, then
/// serves the batch's rows. The finalizer is paused once its staged write has
/// ended and its data and position are in the record, before the record
/// commits, where only the batch's own admission still holds a replacement
/// off. Released once the batch was staged, that admission let the
/// replacement read the table before the batch's record committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reloads_replacement_waits_for_a_staged_cdc_batchs_record() {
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
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder("held_record")
    );
    let object_store_config = || cayenne::metadata::ObjectStoreConfig {
        url: url::Url::parse(&data_url).expect("data url"),
        store: Arc::clone(&store),
    };
    let table = Arc::new(
        CayenneTableProviderBuilder::new(
            Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
        )
        .with_object_store(object_store_config())
        .create(CreateTableOptions {
            table_name: "held_record".into(),
            schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            primary_key: vec!["id".into()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec!["id".into()]))),
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                cdc_durability: CdcDurability::File,
                deletion_mode: DeletionMode::Key,
                compaction_background_interval_ms: 0,
                // Written to files, the batch's rows are readable only once its
                // finalizer publishes them, never from the catalog's state
                // before its record commits.
                inline_max_rows: 0,
                inline_max_bytes: 0,
                inline_max_buffer_bytes: 0,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create table"),
    );
    let backend = CayenneChangeSinkBackend::try_new(ChangeSinkContext::new(
        TableReference::bare("held_record"),
        Arc::clone(&table) as Arc<dyn TableProvider>,
    ))
    .expect("native backend");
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
    let saver = Arc::clone(&catalog);
    let position: runtime_acceleration::change_sink::PositionWrite = Box::pin(async move {
        saver
            .set_sidecar_value("spice_sys_applied_lsn/held_record", Some(b"lsn 7".to_vec()))
            .await
            .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)
    });
    let (change, _) = ChangeBatch::cdc(CdcBatch::try_new(record).expect("CDC batch")).into_parts();
    let mut write = backend
        .apply(
            change,
            WriteOptions {
                recovery: Recovery::Durable,
                ..WriteOptions::default()
            },
            &ctx,
            vec![position],
        )
        .await
        .expect("stage the CDC batch");
    let finalizer = write
        .finalizer
        .take()
        .expect("precondition: the staged batch commits its record in its finalizer");

    tokio::time::timeout(Duration::from_secs(30), table.quiesce())
        .await
        .expect("the first table's maintenance stops");
    let mut pause = super::record_commit_pause::arm(table.table_id());
    let finalizing = tokio::spawn(finalizer);
    let paused = pause.reached().await;
    let admitted_before_the_record_commits = table.admitted_writes_running();
    let opening = {
        let builder = CayenneTableProviderBuilder::new(
            Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
        )
        .with_object_store(object_store_config())
        .with_snapshot_dir_pins(table.snapshot_dir_pins());
        tokio::spawn(async move { builder.open("held_record").await })
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !table.is_handed_over() {
        assert!(
            !opening.is_finished() && std::time::Instant::now() < deadline,
            "the replacement's open closes the first table to new writes"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // The record stays uncommitted until the open ends or 5 s pass: an open
    // that does not wait for it ends well within that once the first table is
    // closed, having read the table without the batch.
    let mut opening = opening;
    let opened_while_held = tokio::time::timeout(Duration::from_secs(5), &mut opening)
        .await
        .ok();
    let open_waited_for_the_record = opened_while_held.is_none();
    pause.resume();
    tokio::time::timeout(Duration::from_secs(30), finalizing)
        .await
        .expect("the finalizer ends")
        .expect("the finalizer's task ran")
        .expect("the batch's record commits and its rows publish");
    let opened = match opened_while_held {
        Some(opened) => opened,
        None => tokio::time::timeout(Duration::from_secs(30), opening)
            .await
            .expect("the open ends once the record has committed"),
    };
    let replacement = opened
        .expect("the open task ran")
        .expect("open the replacement over the pins");
    let scan = SessionContext::new();
    scan.register_table("t", Arc::new(replacement))
        .expect("register the replacement");
    let ids: Vec<i64> = scan
        .sql("SELECT id FROM t ORDER BY id")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("scan the replacement")
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .values()
                .to_vec()
        })
        .collect();

    assert!(
        paused,
        "precondition: the finalizer reached its record's commit"
    );
    assert_eq!(
        admitted_before_the_record_commits, 1,
        "the batch's admission is held until its record commits"
    );
    assert!(
        open_waited_for_the_record,
        "the replacement's open waits for the staged batch's record"
    );
    assert_eq!(ids, vec![1, 2], "the rows the replacement serves");
    // Read back from the store by a catalog that holds nothing in memory.
    let reopened = ObjectNativeCatalog::open_or_create_at(
        Arc::clone(&store),
        object_store::path::Path::from("state/cayenne/v1/catalog"),
        "s3://bucket/state/cayenne/v1",
    )
    .await
    .expect("reopen the object-native catalog");
    assert_eq!(
        reopened
            .sidecar_value("spice_sys_applied_lsn/held_record")
            .await
            .expect("read the position"),
        Some(b"lsn 7".to_vec()),
        "the batch's position commits with its record"
    );
}

/// A store that holds the first head write made after it is armed, once that
/// write has landed, until the test lets it go: the write whose commit it is
/// then pauses just after it committed. No read of the head is answered
/// meanwhile: the log reads the head back when its write goes unanswered, and
/// would find the commit there.
#[derive(Debug)]
struct HoldsAHeadWrite {
    inner: Arc<dyn object_store::ObjectStore>,
    armed: parking_lot::Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::watch::Receiver<bool>,
        )>,
    >,
    /// Turns `true` once the test lets the held write go.
    held: parking_lot::Mutex<Option<tokio::sync::watch::Receiver<bool>>>,
}

impl HoldsAHeadWrite {
    /// Hold the next head write. Returns the signal that it landed and is held,
    /// and the sender that lets it go.
    fn arm(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::watch::Sender<bool>,
    ) {
        let (reached, reached_rx) = tokio::sync::oneshot::channel();
        let (resume, resumed) = tokio::sync::watch::channel(false);
        *self.armed.lock() = Some((reached, resumed));
        (reached_rx, resume)
    }

    /// Wait until the test lets a held write go.
    async fn let_go(&self) {
        let held = self.held.lock().clone();
        if let Some(mut resumed) = held {
            let _ = resumed.wait_for(|resumed| *resumed).await;
        }
    }
}

impl std::fmt::Display for HoldsAHeadWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HoldsAHeadWrite")
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for HoldsAHeadWrite {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let result = self.inner.put_opts(location, payload, opts).await;
        if result.is_ok() && location.filename() == Some("head") {
            let armed = self.armed.lock().take();
            if let Some((reached, resumed)) = armed {
                *self.held.lock() = Some(resumed);
                let _ = reached.send(());
                self.let_go().await;
            }
        }
        result
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if location.filename() == Some("head") {
            self.let_go().await;
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A replaced scope's delete and the insert of its rows are one write of the
/// table: a table opened over this one's pins by a reload once the delete has
/// committed waits for the insert, then serves the scope's new rows. Admitted
/// as two writes, the insert was refused once the replacement had taken over,
/// and the scope's rows were gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reloads_replacement_waits_for_both_legs_of_a_scope_replacement() {
    use cayenne::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};

    let name = "scope_replacement";
    let held = Arc::new(HoldsAHeadWrite {
        inner: Arc::new(object_store::memory::InMemory::new()),
        armed: parking_lot::Mutex::new(None),
        held: parking_lot::Mutex::new(None),
    });
    let store: Arc<dyn object_store::ObjectStore> = Arc::clone(&held) as _;
    let catalog = Arc::new(
        ObjectNativeCatalog::open_or_create_at(
            Arc::clone(&store),
            object_store::path::Path::from("state/cayenne/v1/catalog"),
            "s3://bucket/state/cayenne/v1",
        )
        .await
        .expect("object-native catalog"),
    );
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder(name)
    );
    let object_store_config = || cayenne::metadata::ObjectStoreConfig {
        url: url::Url::parse(&data_url).expect("data url"),
        store: Arc::clone(&store),
    };
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let rows = |ids: Vec<i64>, values: Vec<i64>| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Int64Array::from(values)),
            ],
        )
        .expect("rows")
    };
    let runtime = SessionContext::new().runtime_env();
    let table = Arc::new(
        CayenneTableProviderBuilder::new(
            Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
            Arc::clone(&runtime),
        )
        .with_object_store(object_store_config())
        .create(CreateTableOptions {
            table_name: name.into(),
            schema: Arc::clone(&schema),
            primary_key: vec!["id".into()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec!["id".into()]))),
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                cdc_durability: CdcDurability::File,
                deletion_mode: DeletionMode::Key,
                compaction_background_interval_ms: 0,
                inline_max_rows: 0,
                inline_max_bytes: 0,
                inline_max_buffer_bytes: 0,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create table"),
    );
    let backend = CayenneChangeSinkBackend::try_new(ChangeSinkContext::new(
        TableReference::bare(name),
        Arc::clone(&table) as Arc<dyn TableProvider>,
    ))
    .expect("native backend");
    let sink = ChangeSink::new(backend, SessionContext::new(), &Handle::current(), 2);
    let seeded: Vec<i64> = (0..20).collect();
    let seed = sink
        .reserve()
        .await
        .expect("capacity")
        .submit(
            ChangeBatch::append(
                Arc::clone(&schema),
                vec![rows(
                    seeded.clone(),
                    seeded.iter().map(|id| id * 10).collect(),
                )],
            )
            .expect("append"),
            WriteOptions::default(),
        )
        .expect("admit the seed")
        .wait()
        .await
        .expect("seed receipt");
    seed.published().await.expect("publish the seed");
    // Stopped before the store holds a head write: the held write is then the
    // scope replacement's, never a maintenance commit the stop would wait for.
    tokio::time::timeout(Duration::from_secs(30), table.quiesce())
        .await
        .expect("the first table's maintenance stops");

    let (reached, resume) = held.arm();
    let replace = ChangeBatch::Replace {
        rows: ScopedRows::try_new(
            SetKey::from_filters(Arc::clone(&schema), &[col("id").eq(lit(5_i64))])
                .expect("the scope"),
            Arc::clone(&schema),
            vec![rows(vec![5], vec![-1])],
        )
        .expect("the scope's new rows"),
        lane: None,
    };
    let writing = tokio::spawn(async move {
        let receipt = sink
            .reserve()
            .await
            .expect("capacity")
            .submit(replace, WriteOptions::default())
            .expect("admit the scope replacement")
            .wait()
            .await?;
        receipt.published().await
    });
    tokio::time::timeout(Duration::from_secs(30), reached)
        .await
        .expect("the scope replacement commits a record")
        .expect("the held head write signals");
    let opening = {
        let builder = CayenneTableProviderBuilder::new(
            Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
            Arc::clone(&runtime),
        )
        .with_object_store(object_store_config())
        .with_snapshot_dir_pins(table.snapshot_dir_pins());
        tokio::spawn(async move { builder.open(name).await })
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !table.is_handed_over() {
        assert!(
            !opening.is_finished() && std::time::Instant::now() < deadline,
            "the replacement's open closes the first table to new writes"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    resume.send(true).expect("the head write is held");
    let written = tokio::time::timeout(Duration::from_secs(30), writing)
        .await
        .expect("the scope replacement ends")
        .expect("the scope replacement task ran");
    let replacement = tokio::time::timeout(Duration::from_secs(30), opening)
        .await
        .expect("the open ends once the scope replacement has")
        .expect("the open task ran")
        .expect("open the replacement over the pins");
    let scan = SessionContext::new();
    scan.register_table("t", Arc::new(replacement))
        .expect("register the replacement");
    let served: Vec<(i64, i64)> = scan
        .sql("SELECT id, v FROM t ORDER BY id")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("scan the replacement")
        .iter()
        .flat_map(|batch| {
            let ids = batch
                .column(0)
                .as_primitive::<arrow::datatypes::Int64Type>();
            let values = batch
                .column(1)
                .as_primitive::<arrow::datatypes::Int64Type>();
            (0..batch.num_rows())
                .map(|row| (ids.value(row), values.value(row)))
                .collect::<Vec<_>>()
        })
        .collect();

    assert!(
        written.is_ok(),
        "the scope replacement commits both its delete and its insert: {written:?}"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<(i64, i64)> = seeded
        .iter()
        .map(|&id| (id, if id == 5 { -1 } else { id * 10 }))
        .collect();
    assert_eq!(served, expected, "the rows the replacement serves");
}

/// What queries returned around one source transaction: `(id, v)` rows, sorted.
struct AroundATransaction {
    before: Vec<(i64, i64)>,
    /// A query that captured its rows while the transaction was published.
    during: Vec<(i64, i64)>,
    /// A query that started after the transaction was acknowledged as published.
    acknowledged: Vec<(i64, i64)>,
    /// How long after that acknowledgement queries returned `expected`.
    settled_after: Duration,
    expected: Vec<(i64, i64)>,
}

async fn id_value_rows(ctx: &SessionContext, table: &Arc<CayenneTableProvider>) -> Vec<(i64, i64)> {
    let mut rows: Vec<(i64, i64)> = ctx
        .read_table(Arc::clone(table) as Arc<dyn TableProvider>)
        .expect("plan the scan")
        .collect()
        .await
        .expect("scan")
        .iter()
        .flat_map(|batch| {
            let ids = batch
                .column(0)
                .as_primitive::<arrow::datatypes::Int64Type>();
            let values = batch
                .column(1)
                .as_primitive::<arrow::datatypes::Int64Type>();
            (0..batch.num_rows())
                .map(|row| (ids.value(row), values.value(row)))
                .collect::<Vec<_>>()
        })
        .collect();
    rows.sort_unstable();
    rows
}

/// A table of the 20 rows `(id, id * 10)`.
#[derive(Clone, Copy)]
struct TransactionTarget {
    name: &'static str,
    deletion_mode: DeletionMode,
    /// The source's key is always `id`. Without one of its own, the table
    /// appends every write to its current snapshot and deletes by position.
    primary_key: &'static [&'static str],
    /// Whether the parity of `v` picks a row's partition.
    partitioned: bool,
    /// Whether the metastore is object-native, which commits a transaction as
    /// one record, or SQLite, where each part of it commits by itself.
    object_native: bool,
    /// How old a view queries may reuse.
    lag: Duration,
}

impl TransactionTarget {
    fn upserting_by_id(name: &'static str, deletion_mode: DeletionMode) -> Self {
        Self {
            name,
            deletion_mode,
            primary_key: &["id"],
            partitioned: false,
            object_native: true,
            // What the runtime sets for a read-only `refresh_mode: changes`.
            lag: Duration::from_secs(1),
        }
    }
}

struct TargetTable {
    table: Arc<CayenneTableProvider>,
    catalog: Arc<dyn MetadataCatalog>,
    _dir: tempfile::TempDir,
}

impl TransactionTarget {
    async fn create(self, ctx: &SessionContext) -> TargetTable {
        use cayenne::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};

        let dir = tempfile::tempdir().expect("table directory");
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let (catalog, base_path): (Arc<dyn MetadataCatalog>, String) = if self.object_native {
            let catalog = ObjectNativeCatalog::open_or_create_at(
                Arc::clone(&store),
                object_store::path::Path::from("state/cayenne/v1/catalog"),
                "s3://bucket/state/cayenne/v1",
            )
            .await
            .expect("object-native catalog");
            let data_url = format!(
                "s3://bucket/{}/{}/data",
                catalog.datasets_prefix(),
                new_dataset_folder(self.name)
            );
            (Arc::new(catalog), data_url)
        } else {
            let catalog = CayenneCatalog::new(format!(
                "sqlite://{}",
                dir.path().join("catalog.db").display()
            ))
            .expect("SQLite catalog");
            catalog.init().await.expect("initialize catalog");
            let data = dir.path().join("data").to_string_lossy().into_owned();
            (Arc::new(catalog), data)
        };
        let mut builder = CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
            .with_scan_view_reuse(cayenne::ScanViewReuse::WithinLag(self.lag));
        if self.object_native {
            builder = builder.with_object_store(cayenne::metadata::ObjectStoreConfig {
                url: url::Url::parse(&base_path).expect("data url"),
                store,
            });
        }
        if self.partitioned {
            builder = builder.with_partition_key(vec![
                cayenne::provider::partition_key::PartitionKeyField {
                    name: "slot".to_string(),
                    expression: "v % 2".to_string(),
                    expr: col("v") % lit(2_i64),
                },
            ]);
        }
        let primary_key: Vec<String> = self.primary_key.iter().map(ToString::to_string).collect();
        let table = builder
            .create(CreateTableOptions {
                table_name: self.name.into(),
                schema: Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("v", DataType::Int64, false),
                ])),
                on_conflict: (!primary_key.is_empty())
                    .then(|| OnConflict::Upsert(ColumnReference::new(primary_key.clone()))),
                primary_key,
                base_path,
                partition_column: None,
                vortex_config: VortexConfig {
                    cdc_durability: CdcDurability::File,
                    deletion_mode: self.deletion_mode,
                    compaction_background_interval_ms: 0,
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    inline_max_buffer_bytes: 0,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create table");
        TargetTable {
            table: Arc::new(table),
            catalog,
            _dir: dir,
        }
    }
}

fn id_value_batch(schema: &SchemaRef, rows: &[(i64, i64)]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
        ],
    )
    .expect("rows")
}

/// `(op, id, v)` in source order, each naming `id` as its key.
fn source_transaction(schema: &SchemaRef, changes: &[(&str, i64, i64)]) -> ChangeBatch {
    use arrow::{
        array::{ListArray, StructArray},
        buffer::OffsetBuffer,
    };

    let count = changes.len();
    let rows: Vec<(i64, i64)> = changes.iter().map(|&(_, id, v)| (id, v)).collect();
    let record = RecordBatch::try_new(
        Arc::new(data_components::cdc::changes_schema(schema)),
        vec![
            Arc::new(StringArray::from_iter_values(
                changes.iter().map(|change| change.0),
            )),
            Arc::new(
                ListArray::try_new(
                    Arc::new(Field::new("item", DataType::Utf8, false)),
                    OffsetBuffer::from_lengths(std::iter::repeat_n(1, count)),
                    Arc::new(StringArray::from(vec!["id"; count])),
                    None,
                )
                .expect("keys"),
            ),
            Arc::new(StructArray::from(id_value_batch(schema, &rows))),
        ],
    )
    .expect("source changes");
    ChangeBatch::cdc(CdcBatch::try_new(record).expect("CDC batch"))
}

fn save_position(
    catalog: &Arc<dyn MetadataCatalog>,
    table: &str,
    lsn: i64,
) -> runtime_acceleration::change_sink::PositionWrite {
    let catalog = Arc::clone(catalog);
    let key = format!("spice_sys_applied_lsn/{table}");
    Box::pin(async move {
        catalog
            .as_ref()
            .as_any()
            .downcast_ref::<cayenne::metastore::object_native::ObjectNativeCatalog>()
            .expect("only the object-native metastore commits positions")
            .set_sidecar_value(&key, Some(format!("lsn {lsn}").into_bytes()))
            .await
            .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)
    })
}

/// Apply one source transaction, `(op, id, v)` in source order, through the
/// change sink to `target`, with a query waiting for the listing fence behind
/// the transaction's first publish. The fence serves its waiters in order, so
/// the query captures its rows right after that publish.
async fn query_during_a_transactions_publish(
    target: TransactionTarget,
    changes: &[(&str, i64, i64)],
) -> AroundATransaction {
    let TransactionTarget { name, .. } = target;
    let ctx = SessionContext::new();
    let TargetTable {
        table,
        catalog,
        _dir,
    } = target.create(&ctx).await;
    let schema = table.schema();
    let backend = CayenneChangeSinkBackend::try_new(ChangeSinkContext::new(
        TableReference::bare(name),
        Arc::clone(&table) as Arc<dyn TableProvider>,
    ))
    .expect("native backend");
    let sink = ChangeSink::new(backend, SessionContext::new(), &Handle::current(), 2);

    let before: Vec<(i64, i64)> = (0..20).map(|id| (id, id * 10)).collect();
    sink.reserve()
        .await
        .expect("capacity")
        .submit(
            ChangeBatch::append(Arc::clone(&schema), vec![id_value_batch(&schema, &before)])
                .expect("append"),
            WriteOptions::default(),
        )
        .expect("admit the seed")
        .wait()
        .await
        .expect("seed receipt")
        .published()
        .await
        .expect("publish the seed");

    // Expected rows come from the changes, never from the table.
    let mut expected: BTreeMap<i64, i64> = before.iter().copied().collect();
    for &(op, id, v) in changes {
        if op == "d" {
            expected.remove(&id);
        } else {
            expected.insert(id, v);
        }
    }
    let expected: Vec<(i64, i64)> = expected.into_iter().collect();

    if target.lag.is_zero() {
        assert_eq!(id_value_rows(&ctx, &table).await, before);
    }
    let position = save_position(&catalog, name, 7);
    let mut pause = super::record_commit_pause::arm(table.table_id());
    let mut submission = sink
        .reserve()
        .await
        .expect("capacity")
        .submit_with_position(
            source_transaction(&schema, changes),
            WriteOptions {
                recovery: Recovery::Durable,
                ..WriteOptions::default()
            },
            Some(position),
        )
        .expect("admit the transaction");
    let publishing = tokio::spawn(async move {
        let receipt = submission.wait().await?;
        receipt.published().await
    });
    assert!(
        pause.reached().await,
        "precondition: the transaction commits as one record"
    );
    let fence = table.lock_listing_fence_write_owned().await;
    pause.resume();
    // A publish takes the visibility lock, then waits for the fence. Listing
    // the dirty keys takes the visibility lock too, so it stalls from then on.
    tokio::time::timeout(Duration::from_secs(30), async {
        while tokio::time::timeout(Duration::from_millis(100), table.list_dirty_keys(1, None))
            .await
            .is_ok()
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the transaction's first publish waits for the fence");
    let querying = {
        let (ctx, table) = (ctx.clone(), Arc::clone(&table));
        tokio::spawn(async move { id_value_rows(&ctx, &table).await })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !publishing.is_finished(),
        "precondition: the publish waits for the fence"
    );
    drop(fence);

    let during = querying.await.expect("the query ran");
    publishing
        .await
        .expect("the publish ran")
        .expect("publish the transaction");
    let published = std::time::Instant::now();
    let acknowledged = id_value_rows(&ctx, &table).await;
    let mut now = acknowledged.clone();
    while now != expected && published.elapsed() < Duration::from_secs(10) {
        tokio::time::sleep(Duration::from_millis(10)).await;
        now = id_value_rows(&ctx, &table).await;
    }
    assert_eq!(
        now, expected,
        "{name}: the table ends with the source's rows"
    );
    AroundATransaction {
        before,
        during,
        acknowledged,
        settled_after: published.elapsed(),
        expected,
    }
}

/// No query reads part of a transaction, whichever of its rows changed.
async fn assert_shown_whole(target: TransactionTarget, changes: &[(&str, i64, i64)]) {
    let name = target.name;
    let seen = query_during_a_transactions_publish(target, changes).await;
    assert!(
        seen.during == seen.before || seen.during == seen.expected,
        "{name}, {changes:?}: a query read {} rows, neither the {} from before the transaction \
         nor the {} from after it. Once it was published, the next query read {} rows, and \
         queries were right {:?} later",
        seen.during.len(),
        seen.before.len(),
        seen.expected.len(),
        seen.acknowledged.len(),
        seen.settled_after,
    );
}

const INSERTED_AGAIN: &[(&str, i64, i64)] = &[("d", 5, 50), ("c", 5, -1)];
const MOVED_TO_ANOTHER_KEY: &[(&str, i64, i64)] = &[("d", 5, 50), ("c", 100, -1)];

#[tokio::test]
async fn a_row_inserted_again_is_shown_whole_with_key_deletes() {
    let target = TransactionTarget::upserting_by_id("again_by_key", DeletionMode::Key);
    assert_shown_whole(target, INSERTED_AGAIN).await;
}

#[tokio::test]
async fn a_row_inserted_again_is_shown_whole_with_position_deletes() {
    let target = TransactionTarget::upserting_by_id("again_by_position", DeletionMode::Position);
    assert_shown_whole(target, INSERTED_AGAIN).await;
}

#[tokio::test]
async fn a_row_inserted_again_into_another_partition_is_shown_whole() {
    let target = TransactionTarget {
        partitioned: true,
        ..TransactionTarget::upserting_by_id("again_elsewhere", DeletionMode::Key)
    };
    assert_shown_whole(target, INSERTED_AGAIN).await;
}

#[tokio::test]
async fn a_row_moved_to_another_key_is_shown_whole() {
    let target = TransactionTarget::upserting_by_id("moved", DeletionMode::Key);
    assert_shown_whole(target, MOVED_TO_ANOTHER_KEY).await;
}

#[tokio::test]
async fn a_row_deleted_by_part_of_the_primary_key_is_shown_whole() {
    let target = TransactionTarget {
        primary_key: &["id", "v"],
        ..TransactionTarget::upserting_by_id("wider_key", DeletionMode::Key)
    };
    assert_shown_whole(target, INSERTED_AGAIN).await;
}

#[tokio::test]
async fn a_transaction_is_shown_whole_without_view_reuse() {
    let target = TransactionTarget {
        lag: Duration::ZERO,
        ..TransactionTarget::upserting_by_id("no_reuse", DeletionMode::Key)
    };
    assert_shown_whole(target, INSERTED_AGAIN).await;
}

/// A user's `INSERT`.
async fn insert_rows(ctx: &SessionContext, table: &CayenneTableProvider, rows: &[(i64, i64)]) {
    let schema = table.schema();
    let input = vec![vec![id_value_batch(&schema, rows)]];
    let input = MemorySourceConfig::try_new_exec(&input, schema, None).expect("input");
    let insert = table
        .insert_into(&ctx.state(), input, InsertOp::Append)
        .await
        .expect("plan the insert");
    collect(insert, ctx.task_ctx()).await.expect("insert");
}

async fn publish(mut submission: runtime_acceleration::change_sink::Submission) {
    let receipt = submission.wait().await.expect("receipt");
    receipt.published().await.expect("publish");
}

/// A query that lists the table's files once a commit names a transaction's
/// files, and before the transaction's deletes are published, reads none of it
/// or all of it, whether or not the table was queried before. That commit is
/// the transaction's own, or a user's insert that takes its changes along.
#[tokio::test]
async fn a_query_that_can_list_a_transactions_files_reads_it_whole() {
    for (name, queried, user_inserts, changes) in [
        ("queried_again", true, false, INSERTED_AGAIN),
        ("queried_moved", true, false, MOVED_TO_ANOTHER_KEY),
        ("idle_again", false, false, INSERTED_AGAIN),
        ("inserting_again", true, true, INSERTED_AGAIN),
        ("inserting_moved", true, true, MOVED_TO_ANOTHER_KEY),
    ] {
        let ctx = SessionContext::new();
        let target = TransactionTarget {
            lag: Duration::ZERO,
            primary_key: &[],
            ..TransactionTarget::upserting_by_id(name, DeletionMode::Position)
        }
        .create(&ctx)
        .await;
        let table = Arc::clone(&target.table);
        let schema = table.schema();
        let backend = CayenneChangeSinkBackend::try_new(ChangeSinkContext::new(
            TableReference::bare(name),
            Arc::clone(&table) as Arc<dyn TableProvider>,
        ))
        .expect("native backend");
        let sink = ChangeSink::new(backend, SessionContext::new(), &Handle::current(), 2);
        let mut lsn = 0;
        let mut submit = async |changes: &[(&str, i64, i64)]| {
            lsn += 1;
            sink.reserve()
                .await
                .expect("capacity")
                .submit_with_position(
                    source_transaction(&schema, changes),
                    WriteOptions {
                        recovery: Recovery::Durable,
                        ..WriteOptions::default()
                    },
                    Some(save_position(&target.catalog, name, lsn)),
                )
                .expect("admit the transaction")
        };
        publish(submit(&[("c", 5, 50), ("c", 6, 60)]).await).await;
        let before = vec![(5, 50), (6, 60)];
        if queried {
            assert_eq!(id_value_rows(&ctx, &table).await, before);
        }

        let paused_at = if user_inserts {
            table.table_id().to_string()
        } else {
            super::record_commit_pause::committed(table.table_id())
        };
        let mut pause = super::record_commit_pause::arm(&paused_at);
        let publishing = tokio::spawn(publish(submit(changes).await));
        assert!(pause.reached().await, "precondition: one record");
        let mut expected = if changes == MOVED_TO_ANOTHER_KEY {
            vec![(6, 60), (100, -1)]
        } else {
            vec![(5, -1), (6, 60)]
        };
        if user_inserts {
            let inserting = insert_rows(&ctx, &table, &[(200, 7)]);
            tokio::time::timeout(Duration::from_secs(20), inserting)
                .await
                .expect("a user's insert does not wait for the transaction");
            expected.push((200, 7));
        }
        let mut querying = tokio::spawn({
            let (ctx, table) = (ctx.clone(), Arc::clone(&table));
            async move { id_value_rows(&ctx, &table).await }
        });
        if queried && !user_inserts {
            let during = tokio::time::timeout(Duration::from_secs(20), &mut querying)
                .await
                .expect("the query does not wait for the transaction");
            assert_eq!(during.expect("the query ran"), before, "{name}");
            pause.resume();
        } else {
            if let Ok(during) =
                tokio::time::timeout(Duration::from_millis(300), &mut querying).await
            {
                panic!("{name}: the query did not wait and read {during:?}");
            }
            pause.resume();
            assert_eq!(querying.await.expect("the query ran"), expected, "{name}");
        }
        publishing.await.expect("the publish ran");
        assert_eq!(id_value_rows(&ctx, &table).await, expected, "{name}");
    }
}

/// The ids it was told to delete.
#[derive(Debug, Default)]
struct DeletedIds(parking_lot::Mutex<Vec<i64>>);

#[async_trait::async_trait]
impl spice_table::Index for DeletedIds {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn name(&self) -> &'static str {
        "deleted_ids"
    }

    fn required_columns(&self) -> Vec<String> {
        vec!["id".to_string()]
    }

    // It records each delete as soon as it is handed one.
    fn publication(&self, _window: spice_table::WriteWindow) -> spice_table::IndexPublication {
        spice_table::IndexPublication::AsItWrites
    }

    async fn prepare_publish(&self) -> Result<Option<Box<dyn spice_table::PreparedPublication>>> {
        Ok(None)
    }

    async fn delete_by_keys(&self, keys: RecordBatch) -> Result<()> {
        let ids = keys.column(0).as_primitive::<arrow::datatypes::Int64Type>();
        self.0.lock().extend(ids.values());
        Ok(())
    }
}

/// A delete from an indexed table without a primary key scans the table for the
/// index entries to remove. That scan neither waits for the batch it is part of
/// nor misses the rows the batch wrote before the delete.
#[tokio::test]
async fn a_batchs_own_scan_reads_what_the_batch_wrote() {
    let (always, seldom) = (Duration::ZERO, Duration::from_mins(10));
    for (name, one_record, queried, lag) in [
        ("index_queried", false, true, always),
        ("index_never_queried", false, false, always),
        ("index_queried_within_lag", false, true, seldom),
        ("index_one_record_queried", true, true, always),
        ("index_one_record_never_queried", true, false, always),
        ("index_one_record_queried_within_lag", true, true, seldom),
    ] {
        let ctx = SessionContext::new();
        let target = TransactionTarget {
            object_native: one_record,
            lag,
            primary_key: &[],
            ..TransactionTarget::upserting_by_id(name, DeletionMode::Position)
        }
        .create(&ctx)
        .await;
        let schema = target.table.schema();
        let index = Arc::new(DeletedIds::default());
        let indexed = spice_table::SpiceTable::over(
            Arc::new(
                spice_table::IndexLayer::new()
                    .add_index(Arc::clone(&index) as Arc<dyn spice_table::Index + Send + Sync>),
            ),
            Arc::clone(&target.table) as Arc<dyn TableProvider>,
        );
        let backend = CayenneChangeSinkBackend::try_new(ChangeSinkContext::new(
            TableReference::bare(name),
            indexed as Arc<dyn TableProvider>,
        ))
        .expect("native backend");
        let sink = ChangeSink::new(backend, SessionContext::new(), &Handle::current(), 2);
        let apply = async |changes: &[(&str, i64, i64)], lsn: i64| {
            let submission = sink
                .reserve()
                .await
                .expect("capacity")
                .submit_with_position(
                    source_transaction(&schema, changes),
                    WriteOptions {
                        recovery: Recovery::Durable,
                        ..WriteOptions::default()
                    },
                    one_record.then(|| save_position(&target.catalog, name, lsn)),
                )
                .expect("admit the transaction");
            publish(submission).await;
        };
        apply(&[("c", 5, 50), ("c", 6, 60)], 0).await;
        if queried {
            assert_eq!(id_value_rows(&ctx, &target.table).await, [(5, 50), (6, 60)]);
        }
        index.0.lock().clear();
        let changes = [("c", 100, 1), ("d", 100, 1), ("d", 5, 50), ("c", 5, -1)];
        let transaction = apply(&changes, 1);
        tokio::time::timeout(Duration::from_secs(20), transaction)
            .await
            .expect("the batch does not wait for itself");
        let mut deleted = index.0.lock().clone();
        deleted.sort_unstable();
        assert_eq!(deleted, [5, 100], "{name}: the index entries removed");
        if lag.is_zero() {
            assert_eq!(id_value_rows(&ctx, &target.table).await, [(5, -1), (6, 60)]);
        }
    }
}

/// While a transaction is partly visible, a query reads the table from before
/// it: the last view, if that was fresh enough when the transaction began,
/// however long it takes, and otherwise what the transaction captured. Only a
/// query of a table nobody queried waits.
#[tokio::test]
async fn a_query_reads_the_table_from_before_the_transaction() {
    let ctx = SessionContext::new();
    let query = |target: &TargetTable| {
        let (ctx, table) = (ctx.clone(), Arc::clone(&target.table));
        async move { id_value_rows(&ctx, &table).await }
    };
    let lag = Duration::from_secs(2);
    let mut targets = Vec::new();
    for (name, lag) in [
        ("reusing", lag),
        ("capturing", Duration::ZERO),
        ("idle", Duration::ZERO),
    ] {
        let target = TransactionTarget {
            lag,
            ..TransactionTarget::upserting_by_id(name, DeletionMode::Key)
        }
        .create(&ctx)
        .await;
        insert_rows(&ctx, &target.table, &[(1, 10)]).await;
        // An empty view is reused only at the current version.
        if name != "idle" {
            assert_eq!(query(&target).await, [(1, 10)]);
        }
        targets.push(target);
    }
    let mut held = Vec::new();
    for target in &targets {
        let before = target.table.capture_before_batch().await;
        held.push(target.table.show_batch_whole(before).await);
    }
    tokio::time::sleep(lag + Duration::from_millis(100)).await;
    for target in &targets[..2] {
        let read = tokio::time::timeout(Duration::from_secs(10), query(target)).await;
        assert_eq!(read.expect("the query does not wait"), [(1, 10)]);
    }
    let waiting = tokio::spawn(query(&targets[2]));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !waiting.is_finished(),
        "nothing was captured for a table nobody queried, so the query waits"
    );
    drop(held);
    assert_eq!(waiting.await.expect("the query ran"), [(1, 10)]);
}

/// Transaction `lsn` deletes row 5 and inserts it again, and moves another row
/// to a new key, each with `v = lsn`.
fn rewrite_and_move(lsn: i64) -> [(&'static str, i64, i64); 4] {
    [
        ("d", 5, 0),
        ("c", 5, lsn),
        ("d", 1_000 + lsn - 1, 0),
        ("c", 1_000 + lsn, lsn),
    ]
}

/// Queries in a loop while the table applies [`rewrite_and_move`] transactions:
/// each reads all 20 rows, as one of the transactions left them, and never an
/// earlier one than before.
///
/// Only the object-native metastore saves positions.
async fn assert_queries_read_whole_transactions(
    name: &'static str,
    object_native: bool,
    save_positions: bool,
) {
    const TRANSACTIONS: i64 = 60;
    let ctx = SessionContext::new();
    let target = TransactionTarget {
        lag: Duration::ZERO,
        object_native,
        ..TransactionTarget::upserting_by_id(name, DeletionMode::Key)
    }
    .create(&ctx)
    .await;
    let schema = target.table.schema();
    let backend = CayenneChangeSinkBackend::try_new(ChangeSinkContext::new(
        TableReference::bare(name),
        Arc::clone(&target.table) as Arc<dyn TableProvider>,
    ))
    .expect("native backend");
    let sink = ChangeSink::new(backend, SessionContext::new(), &Handle::current(), 2);
    let first_rows: Vec<(&str, i64, i64)> = (0..19)
        .map(|id| ("c", id, 0))
        .chain([("c", 1_000, 0)])
        .collect();
    let apply = async |changes: &[(&str, i64, i64)], lsn: i64| {
        sink.reserve()
            .await
            .expect("capacity")
            .submit_with_position(
                source_transaction(&schema, changes),
                WriteOptions {
                    recovery: Recovery::Durable,
                    ..WriteOptions::default()
                },
                save_positions.then(|| save_position(&target.catalog, name, lsn)),
            )
            .expect("admit the transaction")
            .wait()
            .await
            .expect("receipt")
            .published()
            .await
            .expect("publish");
    };
    apply(&first_rows, 0).await;

    let (stop, stopped) = tokio::sync::watch::channel(false);
    let table = Arc::clone(&target.table);
    let reader = tokio::spawn(async move {
        let ctx = SessionContext::new();
        let mut seen = Vec::new();
        loop {
            let last = *stopped.borrow();
            let rows = id_value_rows(&ctx, &table).await;
            let lsn = rows.iter().find(|row| row.0 == 5).map(|row| row.1);
            let whole = lsn.map(|lsn| {
                (0..19)
                    .map(|id| (id, if id == 5 { lsn } else { 0 }))
                    .chain([(1_000 + lsn, lsn)])
                    .collect::<Vec<_>>()
            });
            assert_eq!(Some(&rows), whole.as_ref(), "part of a transaction");
            let lsn = lsn.unwrap_or_default();
            assert!(
                seen.last().is_none_or(|&before| before <= lsn),
                "went back from {seen:?} to {lsn}"
            );
            if seen.last() != Some(&lsn) {
                seen.push(lsn);
            }
            if last {
                return seen;
            }
            tokio::task::yield_now().await;
        }
    });
    for lsn in 1..=TRANSACTIONS {
        apply(&rewrite_and_move(lsn), lsn).await;
    }
    stop.send_replace(true);
    let seen = reader.await.expect("the queries read whole transactions");
    assert_eq!(
        seen.last(),
        Some(&TRANSACTIONS),
        "queries read the last one"
    );
    assert!(
        seen.len() > 5,
        "queries ran while they were applied: {seen:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queries_read_whole_transactions_with_an_object_native_metastore() {
    assert_queries_read_whole_transactions("on_object_native", true, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queries_read_whole_transactions_with_a_sqlite_metastore() {
    assert_queries_read_whole_transactions("on_sqlite", false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queries_read_whole_transactions_without_saved_positions() {
    assert_queries_read_whole_transactions("no_positions", true, false).await;
}
