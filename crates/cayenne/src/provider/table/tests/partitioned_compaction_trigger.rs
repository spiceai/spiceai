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

//! A partitioned table whose keys each hold one small file has nothing to merge,
//! however many keys it has, so its small-file passes decline. That is a
//! partitioned table's settled state, not a passing one: a pass that declines
//! retires the trigger credits it listed, on a table with a primary key as on one
//! without, so idle triggers stop listing the table and reading every file's key,
//! and the next write's file makes it due a pass again.

use super::*;
use crate::metadata::{DeletionMode, ObjectStoreConfig};
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use crate::provider::partition_key::PartitionKeyField;
use arrow::array::Int64Array;
use object_store::memory::InMemory;

const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";
const TABLE: &str = "keyed_events";
/// More keys than the default trigger of eight files, so one write of every key
/// crosses the trigger with files no key holds two of.
const KEYS: i64 = 12;
/// Rows of each key in the first write: one streamed segment holds them all,
/// and with incompressible values each key's file stays below the 1 MiB
/// target's Small bound (256 KiB) while together they exceed it, so the Small
/// tier qualifies by bytes, as a table with a primary key needs.
const ROWS_PER_KEY: i64 = 2_000;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("w", DataType::Int64, false),
        Field::new("x", DataType::Int64, false),
    ]))
}

/// Values that do not compress, so each file's size follows its row count.
fn scramble(id: i64, seed: u64) -> i64 {
    let mixed = (u64::from_ne_bytes(id.to_ne_bytes()) ^ seed)
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .rotate_left(29)
        .wrapping_mul(0xBF58_476D_1CE4_E5B9);
    i64::from_ne_bytes(mixed.to_ne_bytes())
}

fn rows(ids: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(Int64Array::from(
                ids.iter().map(|id| scramble(*id, 1)).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                ids.iter().map(|id| scramble(*id, 2)).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                ids.iter().map(|id| scramble(*id, 3)).collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("a batch")
}

async fn keyed_table() -> CayenneTableProvider {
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
            expression: format!("id % {KEYS}"),
            expr: col("id") % datafusion::prelude::lit(KEYS),
        }])
        .create(CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: schema(),
            primary_key: vec!["id".to_string()],
            on_conflict: None,
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                deletion_mode: DeletionMode::Key,
                inline_max_rows: 0,
                inline_max_bytes: 0,
                inline_max_buffer_bytes: 0,
                compaction_background_interval_ms: 3_600_000,
                target_vortex_file_size_mb: 1,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the table")
}

/// Insert `ids`, then run small-file passes until one declines.
async fn settle(provider: &CayenneTableProvider, ids: &[i64]) {
    insert_batch(provider, rows(ids)).await;
    provider
        .drain_in_flight_maintenance()
        .await
        .expect("drain the write's maintenance");
    while provider
        .compact_current_snapshot_small_files()
        .await
        .expect("the pass runs")
    {
        provider
            .drain_in_flight_maintenance()
            .await
            .expect("drain the pass's maintenance");
    }
}

async fn current_files(provider: &CayenneTableProvider) -> Vec<(String, u64)> {
    provider
        .list_snapshot_files_with_sizes(&provider.get_current_snapshot_id())
        .await
        .expect("list the current snapshot")
}

#[tokio::test]
async fn a_keyed_table_with_one_file_per_key_stops_listing_until_a_key_gains_a_file() {
    let provider = keyed_table().await;
    assert!(
        !provider.is_position_based(),
        "premise: a primary-key table on key deletes"
    );
    let trigger = provider.context.compaction_picker_config().trigger_files;
    let keys = usize::try_from(KEYS).expect("key count");
    assert!(keys > trigger, "premise: more keys than the trigger");

    let first: Vec<i64> = (0..KEYS * ROWS_PER_KEY).collect();
    insert_batch(&provider, rows(&first)).await;
    provider
        .drain_in_flight_maintenance()
        .await
        .expect("drain the write's maintenance");
    let written = current_files(&provider).await;
    let tiers = provider.context.compaction_picker_config().tiers;
    let small_bytes: u64 = written.iter().map(|(_, size)| *size).sum();
    assert_eq!(
        (
            written.len(),
            written
                .iter()
                .all(|(_, size)| *size < tiers.small_max_bytes),
            small_bytes >= tiers.small_max_bytes,
        ),
        (keys, true, true),
        "premise: one small file per key, together enough bytes to qualify the Small tier: {written:?}"
    );

    assert!(
        !provider
            .compact_current_snapshot_small_files()
            .await
            .expect("a declined pass is not an error"),
        "no key holds two files, so the pass declines"
    );
    assert_eq!(
        (
            provider
                .new_files_since_last_compaction
                .load(Ordering::Acquire),
            provider.post_write_compaction_due(),
        ),
        (trigger - 1, false),
        "the declined pass retires the credits it listed, so idle triggers stop listing the table"
    );

    // A second file for one key: two files can merge, fewer than qualify a pass.
    let second: Vec<i64> = (0..ROWS_PER_KEY).map(|i| 10_000_000 + i * KEYS).collect();
    settle(&provider, &second).await;
    assert_eq!(
        current_files(&provider).await.len(),
        keys + 1,
        "the other keys' lone files do not qualify a pass for the key that gained a file"
    );

    // Enough keys gain a second file that the files that can merge qualify a
    // pass, which merges every key's two files.
    let gaining = i64::try_from(trigger / 2).expect("trigger");
    let third: Vec<i64> = (1..gaining)
        .flat_map(|key| (0..ROWS_PER_KEY).map(move |i| 10_000_000 + i * KEYS + key))
        .collect();
    settle(&provider, &third).await;
    assert_eq!(
        current_files(&provider).await.len(),
        keys,
        "the keys that gained a file merged their two files"
    );

    // Expected rows come from the generated ids, never from the table.
    let mut expected: Vec<i64> = first.into_iter().chain(second).chain(third).collect();
    expected.sort_unstable();
    assert_eq!(scan_sorted_ids(&provider).await, expected, "every row once");
}

/// A large insert streams into the table as several commits, and each commit
/// gives every key a file of its own, so the table's keys qualify for a merge
/// while the insert is still writing. The merge must not replace the snapshot a
/// later commit of the insert is writing into: the insert succeeds and every
/// row is read once.
#[tokio::test]
async fn a_large_insert_whose_keys_merge_while_it_streams_keeps_every_row() {
    let provider = keyed_table().await;
    let ids: Vec<i64> = (0..KEYS * 16_384).collect();
    let input = MemorySourceConfig::try_new_exec(&[vec![rows(&ids)]], schema(), None)
        .expect("the insert's input");
    let ctx = SessionContext::new();
    let plan = provider
        .insert_into(&ctx.state(), input, InsertOp::Append)
        .await
        .expect("plan the insert");
    let inserted = collect(plan, ctx.task_ctx()).await;
    assert!(
        inserted.is_ok(),
        "the insert succeeds while its keys merge: {:?}",
        inserted.map(|_| ())
    );
    provider
        .drain_in_flight_maintenance()
        .await
        .expect("drain the insert's maintenance");
    assert_eq!(scan_sorted_ids(&provider).await, ids, "every row once");
}
