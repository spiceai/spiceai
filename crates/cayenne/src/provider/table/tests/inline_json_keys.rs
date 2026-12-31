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

//! The JSON keys queries read from inline rows are computed when a query first
//! reads them, at most once per inline entry and key, and kept with the entry.
//!
//! These tests count the documents read, per entry: none while a query is
//! planned, each once however many queries read them, and only an append's own
//! after it. That the answers stay those of the JSON functions over the
//! documents is `json_key_rewrite_test`'s to show.

use super::*;
use crate::json_shred::CayenneJsonKeyRewrite;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use arrow::array::{Int64Array, StringArray};
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::session_state::SessionStateBuilder;
use object_store::memory::InMemory;
use std::fmt::Write as _;

const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("attributes", DataType::Utf8, true),
    ]))
}

/// A table in the object-native location of an in-memory store, with `config`
/// and, when `keyed`, the primary key `id` whose later rows replace earlier ones.
pub(super) async fn table(name: &str, keyed: bool, config: VortexConfig) -> CayenneTableProvider {
    table_in(name, keyed, config, SessionContext::new().runtime_env()).await
}

/// [`table`], counting the memory of its rows in the pool of `runtime_env`.
async fn table_in(
    name: &str,
    keyed: bool,
    config: VortexConfig,
    runtime_env: Arc<RuntimeEnv>,
) -> CayenneTableProvider {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog = ObjectNativeCatalog::open_or_create_at(
        Arc::clone(&bucket),
        ObjectStorePath::from(CATALOG_PREFIX),
        LOCATION,
    )
    .await
    .expect("open the object-native catalog");
    catalog.init().await.expect("init the catalog");
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder(name)
    );
    let key = || vec!["id".to_string()];
    CayenneTableProviderBuilder::new(Arc::new(catalog), runtime_env)
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: bucket,
        })
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: schema(),
            primary_key: if keyed { key() } else { vec![] },
            on_conflict: keyed.then(|| {
                OnConflict::Upsert(
                    datafusion_table_providers::util::column_reference::ColumnReference::new(key()),
                )
            }),
            base_path: data_url,
            partition_column: None,
            vortex_config: VortexConfig {
                compaction_background_interval_ms: 0,
                deletion_mode: crate::metadata::DeletionMode::Key,
                ..config
            },
        })
        .await
        .expect("create the table")
}

/// Rows `ids`, each with the keys the queries read and `extra` members more.
fn rows(ids: std::ops::Range<i64>, extra: usize) -> RecordBatch {
    let documents: Vec<String> = ids
        .clone()
        .map(|id| {
            let mut document = format!(
                "{{\"url.path\": \"/api/v1/items/{}\", \"status\": {}, \"pod\": \"pod-{id}\"",
                id % 3,
                200 + id % 2
            );
            for n in 0..extra {
                write!(document, ", \"k{n}\": {id}").expect("write to a string");
            }
            document.push('}');
            document
        })
        .collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(ids)),
            Arc::new(StringArray::from(documents)),
        ],
    )
    .expect("rows")
}

/// A session that reads JSON keys as the runtime's do; with `dictionaries`,
/// one that reads every string answer as a dictionary.
pub(super) fn session(provider: &CayenneTableProvider, dictionaries: bool) -> SessionContext {
    let rewrite = CayenneJsonKeyRewrite::new();
    let mut state = SessionStateBuilder::new()
        .with_default_features()
        .with_optimizer_rule(Arc::new(if dictionaries {
            rewrite.always_dictionary_answers()
        } else {
            rewrite
        }))
        .build();
    datafusion_functions_json::register_all(&mut state).expect("register the JSON functions");
    let ctx = SessionContext::new_with_state(state);
    ctx.register_table("t", Arc::new(provider.clone_for_write()))
        .expect("register the table");
    ctx
}

/// Two keys of every row.
const STATUS_BY_PATH: &str = "SELECT json_get_str(attributes, 'url.path') AS p, \
     json_get_int(attributes, 'status') AS s, count(*) AS n FROM t GROUP BY 1, 2";

/// `sql`'s plan, which must read inline rows with key columns.
async fn plan(ctx: &SessionContext, sql: &str) -> Arc<dyn ExecutionPlan> {
    let plan = ctx
        .sql(sql)
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("physical plan");
    let rendered = datafusion::physical_plan::displayable(plan.as_ref())
        .indent(true)
        .to_string();
    assert!(
        rendered.contains("json_keys=["),
        "the plan must read the keys of the rows in memory as columns:\n{rendered}"
    );
    plan
}

/// The sum of `sql`'s last column, a count.
async fn counted(ctx: &SessionContext, sql: &str) -> i64 {
    let plan = plan(ctx, sql).await;
    collect(plan, ctx.task_ctx())
        .await
        .expect("execute")
        .iter()
        .map(|batch| {
            let counts = batch
                .column(batch.num_columns() - 1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("a count");
            counts.values().iter().sum::<i64>()
        })
        .sum()
}

/// [`STATUS_BY_PATH`]'s rows as `path|status|count`, sorted.
async fn status_by_path(ctx: &SessionContext) -> Vec<String> {
    let plan = plan(ctx, STATUS_BY_PATH).await;
    let batches = collect(plan, ctx.task_ctx()).await.expect("execute");
    let mut groups = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let value = |column: usize| {
                arrow::util::display::array_value_to_string(batch.column(column), row)
                    .expect("a value")
            };
            groups.push(format!("{}|{}|{}", value(0), value(1), value(2)));
        }
    }
    groups.sort_unstable();
    groups
}

/// What [`STATUS_BY_PATH`] answers over the rows [`rows`] makes for `ids`,
/// worked out from the ids alone.
fn status_by_path_of(ids: impl IntoIterator<Item = i64>) -> Vec<String> {
    let mut groups = std::collections::BTreeMap::new();
    for id in ids {
        *groups.entry((id % 3, 200 + id % 2)).or_insert(0_usize) += 1;
    }
    let mut groups: Vec<String> = groups
        .into_iter()
        .map(|((path, status), rows)| format!("/api/v1/items/{path}|{status}|{rows}"))
        .collect();
    groups.sort_unstable();
    groups
}

/// Every row's id and the `pod` of its document, by id.
async fn pods(ctx: &SessionContext) -> Vec<(i64, String)> {
    let plan = plan(
        ctx,
        "SELECT id, json_get_str(attributes, 'pod') AS pod FROM t",
    )
    .await;
    let batches = collect(plan, ctx.task_ctx()).await.expect("execute");
    let mut pods = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("ids");
        for row in 0..batch.num_rows() {
            pods.push((
                ids.value(row),
                arrow::util::display::array_value_to_string(batch.column(1), row).expect("a pod"),
            ));
        }
    }
    pods.sort_unstable();
    pods
}

/// What [`pods`] answers over the rows [`rows`] makes for `ids`.
fn pods_of(ids: std::ops::Range<i64>) -> Vec<(i64, String)> {
    ids.map(|id| (id, format!("pod-{id}"))).collect()
}

/// For each batch of the inline cache, in sequence order: how many rows it
/// holds, and how many documents were read to compute its key columns, a
/// document once per key.
fn documents_read(provider: &CayenneTableProvider) -> Vec<(usize, usize)> {
    let cache = provider.inlined_cache.load();
    cache
        .batches()
        .map(RecordBatch::num_rows)
        .zip(cache.json_keys().map(json_shred::KeptJsonKeys::rows_read))
        .collect()
}

/// Planning a query, as EXPLAIN does, reads no document. The queries that run
/// read each document once per key, two at the same time included, and after an
/// append only the appended ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queries_read_each_inline_document_once_per_key_and_planning_reads_none() {
    let provider = table("inline_keys_once", false, VortexConfig::default()).await;
    insert_batch(&provider, rows(0..60, 20)).await;
    insert_batch(&provider, rows(60..100, 20)).await;
    let ctx = session(&provider, false);

    let planned = plan(&ctx, STATUS_BY_PATH).await;
    plan(&ctx, STATUS_BY_PATH).await;
    assert_eq!(
        documents_read(&provider),
        vec![(60, 0), (40, 0)],
        "planning a query reads no document"
    );

    let rows_counted: usize = collect(planned, ctx.task_ctx())
        .await
        .expect("execute")
        .iter()
        .map(RecordBatch::num_rows)
        .sum();
    assert_eq!(rows_counted, 6, "three paths, each with two statuses");
    let twice_each = vec![(60, 120), (40, 80)];
    assert_eq!(
        documents_read(&provider),
        twice_each,
        "the first query reads each document once for each of its two keys"
    );

    let (one, other) = tokio::join!(status_by_path(&ctx), status_by_path(&ctx));
    assert_eq!(one, status_by_path_of(0..100));
    assert_eq!(other, status_by_path_of(0..100));
    assert_eq!(
        documents_read(&provider),
        twice_each,
        "later queries read no document for the same keys"
    );

    for other in ["json_get_float", "json_get_str", "json_as_text"] {
        let sql =
            format!("SELECT {other}(attributes, 'status') AS s, count(*) AS n FROM t GROUP BY 1");
        assert_eq!(counted(&ctx, &sql).await, 100);
        assert_eq!(
            documents_read(&provider),
            twice_each,
            "{other} reads the text kept for the key, not the documents"
        );
    }

    let by_pod = "SELECT json_get_str(attributes, 'pod') AS pod, count(*) AS n FROM t \
         WHERE json_get_int(attributes, 'status') = 200 GROUP BY 1";
    let (one, other) = tokio::join!(counted(&ctx, by_pod), counted(&ctx, by_pod));
    assert_eq!((one, other), (50, 50));
    assert_eq!(
        documents_read(&provider),
        vec![(60, 180), (40, 120)],
        "two queries that read one more key at the same time read each document once for it"
    );

    insert_batch(&provider, rows(100..110, 20)).await;
    assert_eq!(status_by_path(&ctx).await, status_by_path_of(0..110));
    assert_eq!(
        documents_read(&provider),
        vec![(60, 180), (40, 120), (10, 20)],
        "a query after an append reads only the appended documents"
    );
}

/// A string answer is returned as a dictionary or as strings as the files of
/// the moment decide: either is made from the values read before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_read_as_a_dictionary_and_as_strings_reads_each_document_once() {
    let provider = table("inline_keys_types", false, VortexConfig::default()).await;
    insert_batch(&provider, rows(0..60, 20)).await;
    for dictionaries in [false, true, true, false] {
        let ctx = session(&provider, dictionaries);
        let scan = plan(&ctx, STATUS_BY_PATH).await;
        let rendered = datafusion::physical_plan::displayable(scan.as_ref())
            .set_show_schema(true)
            .indent(true)
            .to_string();
        assert_eq!(
            rendered.contains("Dictionary(UInt32"),
            dictionaries,
            "precondition: the answer's type follows the session:\n{rendered}"
        );
        assert_eq!(status_by_path(&ctx).await, status_by_path_of(0..60));
        assert_eq!(documents_read(&provider), vec![(60, 120)]);
    }
}

/// Rows replaced by a write to a file leave their inline entry. The columns
/// kept for the entry stay with the rows that are left, each row's with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_entry_that_loses_rows_keeps_the_columns_of_those_left() {
    let provider = table("inline_keys_partial", true, VortexConfig::default()).await;
    // More rows than an inline append takes, so they are written to a file.
    let in_file = i64::try_from(INLINE_MAX_ROWS).expect("row count") + 100;
    insert_batch(&provider, rows(in_file - 24..in_file + 36, 20)).await;
    let ctx = session(&provider, false);
    assert_eq!(pods(&ctx).await, pods_of(in_file - 24..in_file + 36));
    assert_eq!(documents_read(&provider), vec![(60, 60)]);

    // The file's rows replace the first 24 of the inline rows.
    insert_batch(&provider, rows(0..in_file, 20)).await;
    assert_eq!(pods(&ctx).await, pods_of(0..in_file + 36));
    assert_eq!(
        documents_read(&provider),
        vec![(36, 0)],
        "no document of the rows left is read again for the same key"
    );
    assert_eq!(
        status_by_path(&ctx).await,
        status_by_path_of(0..in_file + 36)
    );
    assert_eq!(
        documents_read(&provider),
        vec![(36, 72)],
        "keys not read before are read from the rows left"
    );
}

/// Rows replaced by a write that stays in the in-memory CDC tier are hidden
/// from the inline entry by each scan, which leaves the entry and the columns
/// kept for it as they are and returns the columns' values of the rows it
/// does not hide.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_entry_with_rows_hidden_by_the_memory_tier_keeps_its_columns() {
    let provider = table(
        "inline_keys_hidden",
        true,
        VortexConfig {
            cdc_durability: crate::metadata::CdcDurability::Memory,
            cdc_mem_tier_checkpoint_interval_ms: 0,
            cdc_mem_tier_max_age_ms: 0,
            cdc_mem_tier_seal_age_ms: 0,
            ..VortexConfig::default()
        },
    )
    .await;
    provider.install_slot_advancer(Arc::new(NoopAdvancer));
    insert_batch(&provider, rows(10..70, 20)).await;
    let ctx = session(&provider, false);
    assert_eq!(pods(&ctx).await, pods_of(10..70));

    // The first ten of the inline rows are replaced.
    let write = provider
        .write_cdc_append_stream(
            Box::pin(RecordBatchStreamAdapter::new(
                schema(),
                futures::stream::iter([Ok(rows(0..20, 20))]),
            )),
            &ctx.task_ctx(),
        )
        .await
        .expect("write to the in-memory tier");
    if write.has_pending_finalize() {
        write.finish().await.expect("finish the write");
    }
    for _ in 0..2 {
        assert_eq!(pods(&ctx).await, pods_of(0..70));
        assert_eq!(
            documents_read(&provider),
            vec![(60, 60)],
            "the replaced rows are still in the entry, whose documents are read once whatever rows a scan hides"
        );
    }
}

struct NoopAdvancer;

#[async_trait::async_trait]
impl crate::SlotAdvancer for NoopAdvancer {
    async fn on_checkpoint_durable(&self, _durable_epoch: u64) {}
}

/// The kept columns are counted with the inline cache's bytes, never take more
/// than its rows do, and go when the rows leave it. A key that does not fit is
/// read again by every query, with the same answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_kept_columns_are_counted_and_bounded_by_the_rows() {
    const KEYS: usize = 60;
    let provider = table("inline_keys_bound", false, VortexConfig::default()).await;
    insert_batch(&provider, rows(0..1_000, KEYS)).await;
    let ctx = session(&provider, false);
    plan(&ctx, STATUS_BY_PATH).await;
    let rows_alone = provider.inline_cache_resident_bytes();
    assert!(rows_alone > 0, "precondition: the rows are inline");

    assert_eq!(counted(&ctx, STATUS_BY_PATH).await, 1_000);
    let with_two_keys = provider.inline_cache_resident_bytes();
    assert!(
        with_two_keys >= rows_alone + 1_000 * (16 + 8),
        "a string view and an integer per row are counted: {rows_alone} then {with_two_keys}"
    );

    // Each key under three functions: more columns than the rows have bytes for.
    let columns = 3 * KEYS;
    for key in 0..KEYS {
        for function in ["json_get_int", "json_get_float", "json_as_text"] {
            let sql = format!(
                "SELECT {function}(attributes, 'k{key}') AS v, count(*) AS n FROM t GROUP BY 1"
            );
            for _ in 0..2 {
                assert_eq!(counted(&ctx, &sql).await, 1_000, "{sql}");
            }
        }
    }
    let kept = provider
        .inlined_cache
        .load()
        .json_keys()
        .map(json_shred::KeptJsonKeys::columns_kept)
        .sum::<usize>();
    assert!(
        (2..columns).contains(&kept),
        "some columns are kept and some are not: {kept} of {columns}"
    );
    let bounded = provider.inline_cache_resident_bytes();
    assert!(
        bounded <= 2 * rows_alone,
        "the kept columns take at most what the rows take: {rows_alone} then {bounded}"
    );

    provider
        .checkpoint_inlined_data()
        .await
        .expect("flush the inline rows to a file");
    let sql = STATUS_BY_PATH;
    let total: usize = ctx
        .sql(sql)
        .await
        .expect("plan")
        .collect()
        .await
        .expect("execute")
        .iter()
        .map(RecordBatch::num_rows)
        .sum();
    assert_eq!(total, 6);
    assert_eq!(
        provider.inline_cache_resident_bytes(),
        0,
        "the kept columns go with the rows"
    );
}

/// The columns kept for inline rows are counted in the memory pool that counts
/// the rows, beside them. While the pool has no room a query's columns are not
/// kept: it reads the documents and answers the same, and so does the next.
/// Once the pool has room they are kept and counted, and the count goes when
/// the rows do.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_kept_columns_are_counted_in_the_memory_pool_and_not_kept_while_it_is_full() {
    const POOL_BYTES: usize = 1024 * 1024 * 1024;
    const ROWS: usize = 1_000;
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(POOL_BYTES));
    let runtime_env = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool))
        .build_arc()
        .expect("runtime env");
    let provider = table_in(
        "inline_keys_pool",
        false,
        VortexConfig::default(),
        runtime_env,
    )
    .await;
    let resident =
        || usize::try_from(provider.inline_cache_resident_bytes()).expect("the bytes fit a usize");
    let before_rows = pool.reserved();
    insert_batch(&provider, rows(0..1_000, 4)).await;
    // The session's queries count their own memory in another pool, so the
    // table's pool holds only what the table keeps.
    let ctx = session(&provider, false);
    plan(&ctx, STATUS_BY_PATH).await;
    let rows_alone = resident();
    let rows_counted = pool.reserved();
    assert!(
        rows_alone > 0 && rows_counted > before_rows,
        "precondition: the rows are inline and the pool counts them: {rows_alone} bytes, {before_rows} then {rows_counted} counted"
    );

    // Something else holds everything the pool has left.
    let other = MemoryConsumer::new("everything else").register(&pool);
    other.grow(POOL_BYTES - rows_counted);
    for query in 1..=2 {
        assert_eq!(counted(&ctx, STATUS_BY_PATH).await, 1_000);
        assert_eq!(
            documents_read(&provider),
            vec![(ROWS, 2 * ROWS * query)],
            "query {query} reads each document once for each of its two keys"
        );
    }
    let kept = || {
        provider
            .inlined_cache
            .load()
            .json_keys()
            .map(json_shred::KeptJsonKeys::columns_kept)
            .sum::<usize>()
    };
    assert_eq!(kept(), 0, "no column is kept while the pool has no room");
    assert_eq!(
        (resident(), pool.reserved()),
        (rows_alone, POOL_BYTES),
        "the table holds its rows alone, and nothing is counted past the pool's limit"
    );

    drop(other);
    assert_eq!(pool.reserved(), rows_counted);
    assert_eq!(counted(&ctx, STATUS_BY_PATH).await, 1_000);
    let with_keys = resident();
    assert!(
        kept() >= 2 && with_keys >= rows_alone + ROWS * (16 + 8),
        "with room, a string view and an integer per row are kept: {} column(s), {rows_alone} then {with_keys} bytes",
        kept()
    );
    assert_eq!(
        pool.reserved() - rows_counted,
        with_keys - rows_alone,
        "the pool counts what the kept columns hold beside the rows"
    );
    let read = documents_read(&provider);
    assert_eq!(read, vec![(ROWS, 2 * ROWS * 3)]);
    assert_eq!(counted(&ctx, STATUS_BY_PATH).await, 1_000);
    assert_eq!(
        documents_read(&provider),
        read,
        "the kept columns answer the next query"
    );

    provider
        .checkpoint_inlined_data()
        .await
        .expect("flush the inline rows to a file");
    // A scan after the flush replaces the table's cached scan input, the last
    // holder of the flushed rows and their columns.
    let groups: usize = ctx
        .sql(STATUS_BY_PATH)
        .await
        .expect("plan")
        .collect()
        .await
        .expect("execute")
        .iter()
        .map(RecordBatch::num_rows)
        .sum();
    assert_eq!(
        groups, 6,
        "three paths, each with two statuses, from the file"
    );
    assert_eq!(
        (resident(), pool.reserved()),
        (0, before_rows),
        "the columns' count goes with the rows"
    );
}
