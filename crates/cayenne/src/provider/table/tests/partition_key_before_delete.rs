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

//! A statement that deletes rows and then stores their replacements checks
//! the replacements' partition key before it deletes anything: a row whose key
//! cannot be computed is refused by the insert, and refused only then, the
//! rows it replaced would already be gone.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use crate::provider::partition_key::PartitionKeyField;
use arrow::array::Int64Array;
use object_store::memory::InMemory;

const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";
const TABLE: &str = "divided";
/// What a statement refused for the key of [`divided_table`] is told.
const REFUSAL: &str = "Data validation failed for table 'divided': its `partition_by` expression '1000 / v' cannot be computed for a row the statement writes, so nothing was changed. Cause: Arrow error: Divide by zero error";

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

fn rows(rows: &[(i64, i64)]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.1).collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("a batch")
}

/// A table partitioned by `1000 / v`, whose key cannot be computed for a row
/// with `v = 0`, with the default limits on what a write stores inline.
async fn divided_table() -> CayenneTableProvider {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let native = ObjectNativeCatalog::open_or_create_at(
        Arc::clone(&bucket),
        ObjectStorePath::from(CATALOG_PREFIX),
        LOCATION,
    )
    .await
    .expect("open the object-native catalog");
    native.init().await.expect("init the catalog");
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        native.datasets_prefix(),
        new_dataset_folder(TABLE)
    );
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let ctx = SessionContext::new();
    CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: Arc::clone(&bucket),
        })
        .with_partition_key(vec![PartitionKeyField {
            name: "slot".to_string(),
            expression: "1000 / v".to_string(),
            expr: datafusion::prelude::lit(1000_i64) / col("v"),
        }])
        .create(CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: schema(),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig::default(),
        })
        .await
        .expect("create the table")
}

async fn stored(provider: &CayenneTableProvider) -> Vec<(i64, i64)> {
    let ctx = SessionContext::new();
    let plan = provider
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("scan plan");
    let batches = collect(plan, ctx.task_ctx()).await.expect("collect rows");
    let mut rows = Vec::new();
    for batch in &batches {
        let column = |index: usize| {
            batch
                .column(index)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("an integer column")
                .values()
                .to_vec()
        };
        rows.extend(column(0).into_iter().zip(column(1)));
    }
    rows.sort_unstable();
    rows
}

/// A merge whose replacement row has a partition key that cannot be computed
/// fails on that key and leaves the rows it matched stored as they were.
#[tokio::test]
async fn a_merge_to_an_uncomputable_partition_key_changes_nothing() {
    let provider = divided_table().await;
    let seed = [(1, 5), (2, 5), (3, 5), (4, 5)];
    let ctx = SessionContext::new();
    let input = MemorySourceConfig::try_new_exec(&[vec![rows(&seed)]], schema(), None)
        .expect("the insert's input");
    let plan = provider
        .insert_into(&ctx.state(), input, InsertOp::Append)
        .await
        .expect("plan the insert");
    collect(plan, ctx.task_ctx()).await.expect("seed");
    assert_eq!(stored(&provider).await, seed, "premise: the seed is stored");

    // The join's output: the matched key with a value the key divides by.
    let join = MemorySourceConfig::try_new_exec(&[vec![rows(&[(1, 0)])]], schema(), None)
        .expect("the merge's input");
    let target: Arc<dyn TableProvider> = Arc::new(provider.clone_for_write());
    let merge = Arc::new(crate::ddl::CayenneMergeExec::new(
        join,
        target,
        ctx.state(),
        vec!["id".to_string()],
    ));
    let merged = collect(merge, ctx.task_ctx())
        .await
        .map(|_| ())
        .map_err(|error| error.to_string());
    assert!(
        matches!(&merged, Err(error) if error.contains(REFUSAL)),
        "the merge is refused for the key, with the division as its cause: {merged:?}"
    );
    assert_eq!(
        stored(&provider).await,
        seed,
        "the row the failed merge matched is stored as it was"
    );
}

/// An update's validate-only phase, which a statement that updates several
/// tables runs on every one before it writes any, refuses a replacement row
/// whose partition key cannot be computed.
#[tokio::test]
async fn an_update_to_an_uncomputable_partition_key_is_refused_when_prepared() {
    /// Plan `UPDATE … SET v = value WHERE id = 1` and run its validate-only phase.
    async fn prepared(
        provider: &CayenneTableProvider,
        ctx: &SessionContext,
        value: i64,
    ) -> std::result::Result<(), String> {
        let plan = TableProvider::update(
            provider,
            &ctx.state(),
            vec![("v".to_string(), datafusion::prelude::lit(value))],
            vec![col("id").eq(datafusion::prelude::lit(1_i64))],
        )
        .await
        .expect("plan the update");
        data_components::update::prepare_update_plan(plan.as_ref(), ctx.task_ctx())
            .await
            .map_err(|error| error.to_string())
    }

    let provider = divided_table().await;
    let seed = [(1, 5), (2, 5), (3, 5), (4, 5)];
    let ctx = SessionContext::new();
    let input = MemorySourceConfig::try_new_exec(&[vec![rows(&seed)]], schema(), None)
        .expect("the insert's input");
    let plan = provider
        .insert_into(&ctx.state(), input, InsertOp::Append)
        .await
        .expect("plan the insert");
    collect(plan, ctx.task_ctx()).await.expect("seed");

    assert_eq!(
        prepared(&provider, &ctx, 4).await,
        Ok(()),
        "a value the key can be computed for is accepted"
    );
    let refused = prepared(&provider, &ctx, 0).await;
    assert!(
        matches!(&refused, Err(error) if error.contains(REFUSAL)),
        "a value the key divides by is refused for the key, with the division as its cause: {refused:?}"
    );
    assert_eq!(
        stored(&provider).await,
        seed,
        "the validate-only phase changed nothing"
    );
}

/// What a refused statement is told: which expression or column, that nothing
/// was changed, and the cause.
#[test]
fn a_refused_statement_is_told_which_key_failed_and_why() {
    use crate::provider::partition_key::KeyFailure;

    assert_eq!(
        partition_key_failure_message(&KeyFailure::Compute {
            expression: "1000 / v".to_string(),
            source: DataFusionError::ArrowError(
                Box::new(arrow::error::ArrowError::DivideByZero),
                None
            ),
        }),
        "its `partition_by` expression '1000 / v' cannot be computed for a row the statement writes, so nothing was changed. Cause: Arrow error: Divide by zero error"
    );
    assert_eq!(
        partition_key_failure_message(&KeyFailure::Convert {
            column: "v".to_string(),
            cause: "Cannot cast string 'four' to value of Int64 type".to_string(),
        }),
        "column 'v', which its `partition_by` reads, cannot be converted to the table's type for a row the statement writes, so nothing was changed. Cause: Cannot cast string 'four' to value of Int64 type"
    );
}

/// A check whose caller stops waiting before its job has started keeps none
/// of the rows alive: the caller takes them back, and the job does nothing.
#[tokio::test]
async fn a_cancelled_check_leaves_no_rows_with_its_waiting_job() {
    let provider = divided_table().await;
    // More rows than a check computes on its own task, so it queues a job.
    let more_than_on_task: Vec<(i64, i64)> = (0_i64..)
        .take(PARTITION_KEY_CHECK_ON_TASK_MAX_ROWS + 1)
        .map(|id| (id, 5))
        .collect();
    let batches = vec![rows(&more_than_on_task)];
    let column = Arc::downgrade(batches[0].column(0));
    let jobs = parking_lot::Mutex::new(Vec::<Box<dyn FnOnce() + Send>>::new());
    let mut checking =
        Box::pin(provider.check_partition_key_computes_with(&batches, |job| jobs.lock().push(job)));
    assert!(
        futures::FutureExt::now_or_never(&mut checking).is_none(),
        "premise: the check waits for its job"
    );
    drop(checking);
    drop(batches);
    assert!(
        column.upgrade().is_none(),
        "the cancelled check's rows are freed while its job waits"
    );
    let jobs = jobs.into_inner();
    assert_eq!(jobs.len(), 1, "premise: the check queued one job");
    for job in jobs {
        job();
    }
}
