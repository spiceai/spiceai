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

//! A partitioned table's small-file pass counts and merges the files of the
//! keys that hold two or more, and leaves every other key's file where it is.
//! Two things can make a pass rewrite the whole snapshot instead:
//!
//! - a sort or clustering order. A partitioned table's files overlap across keys
//!   whatever the order, so its subset rewrite orders the rows it merges and
//!   every file stays in order;
//! - deletes scoped to a file, or protected snapshots, which only the full
//!   rewrite folds. As every pass counts only the files that can merge, the full
//!   rewrite comes as often as on an unpartitioned table with those files.

use super::*;
use crate::metadata::{DeletionMode, ObjectStoreConfig};
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use crate::provider::partition_key::PartitionKeyField;
use arrow::array::{AsArray, Int64Array};
use object_store::memory::InMemory;

const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";
/// More keys than a table with no primary key needs small files to qualify a
/// pass (a full pick, 32 by default), so one write of every key would qualify
/// one if files no key holds two of counted.
const KEYS: i64 = 40;
/// Rows of each key in a write. With the incompressible `pad`, each key's file
/// stays below the 1 MiB target's Small bound (256 KiB) while together they
/// exceed it, so a table with a primary key, whose Small tier qualifies by
/// bytes, qualifies a pass too.
const ROWS_PER_KEY: i64 = 1_000;
/// Keys that gain a second file of the same rows: their files, a full pick,
/// qualify a pass on their own.
const GAINING: std::ops::Range<i64> = 20..36;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("pad", DataType::Int64, false),
    ]))
}

/// A value in no particular order relative to `id`, so a file holds its rows in
/// `v` order only when a rewrite sorted them.
fn scramble(id: i64) -> i64 {
    let mixed = u64::from_ne_bytes(id.to_ne_bytes())
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .rotate_left(29);
    i64::from_ne_bytes(mixed.to_ne_bytes()) % 1_000_000
}

fn rows(ids: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(Int64Array::from(
                ids.iter().map(|id| scramble(*id)).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                ids.iter()
                    .map(|id| scramble(*id).wrapping_mul(0x2545_F491_4F6C_DD1D))
                    .collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("a batch")
}

/// The first write's ids: `ROWS_PER_KEY` rows of every key.
fn every_key() -> Vec<i64> {
    (0..KEYS * ROWS_PER_KEY).collect()
}

/// Ids of the keys in `keys` that no earlier write used, `count` of each.
fn more_of(keys: std::ops::Range<i64>, count: i64) -> Vec<i64> {
    keys.flat_map(|key| (0..count).map(move |i| 10_000_000 + i * KEYS + key))
        .collect()
}

/// The order a table asks its files to hold their rows in.
#[derive(Clone, Copy)]
enum Layout {
    SortedByV,
    /// A curve over one column orders rows by that column's value, so `v` order
    /// is the curve's order here.
    ClusteredByV,
    Unordered,
}

/// Whether the table has a primary key, which decides how its Small tier
/// qualifies and how its subset rewrite writes.
#[derive(Clone, Copy)]
enum Rows {
    AppendOnly,
    PrimaryKey,
}

struct Table {
    name: String,
    provider: CayenneTableProvider,
    bucket: Arc<dyn ObjectStore>,
    data_prefix: String,
    data_url: String,
    keys: i64,
}

fn partition_key(keys: i64) -> Vec<PartitionKeyField> {
    vec![PartitionKeyField {
        name: "slot".to_string(),
        expression: format!("id % {keys}"),
        expr: col("id") % datafusion::prelude::lit(keys),
    }]
}

async fn open_catalog(bucket: &Arc<dyn ObjectStore>) -> ObjectNativeCatalog {
    ObjectNativeCatalog::open_or_create_at(
        Arc::clone(bucket),
        ObjectStorePath::from(CATALOG_PREFIX),
        LOCATION,
    )
    .await
    .expect("open the object-native catalog")
}

/// The small files that qualify a pass on a table with no primary key
/// ([`super::super::compaction::pick_append_only_candidates`]).
fn files_that_qualify(provider: &CayenneTableProvider) -> usize {
    let cfg = provider.context.compaction_picker_config();
    cfg.max_files_per_pick.max(cfg.trigger_files)
}

/// A table keyed by `id % KEYS` in the object-native location.
async fn keyed_table(name: &str, layout: Layout, keyed_rows: Rows) -> Table {
    keyed_table_of(name, layout, keyed_rows, DeletionMode::Key, schema(), KEYS).await
}

/// A table of `schema` keyed by `id % keys` in the object-native location.
async fn keyed_table_of(
    name: &str,
    layout: Layout,
    keyed_rows: Rows,
    deletion_mode: DeletionMode,
    schema: SchemaRef,
    keys: i64,
) -> Table {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let native = open_catalog(&bucket).await;
    native.init().await.expect("init the catalog");
    let data_prefix = format!(
        "{}/{}/data",
        native.datasets_prefix(),
        new_dataset_folder(name)
    );
    let data_url = format!("s3://bucket/{data_prefix}");
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let ctx = SessionContext::new();
    let provider = CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: Arc::clone(&bucket),
        })
        .with_partition_key(partition_key(keys))
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema,
            primary_key: match keyed_rows {
                Rows::AppendOnly => Vec::new(),
                Rows::PrimaryKey => vec!["id".to_string()],
            },
            on_conflict: None,
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                sort_columns: match layout {
                    Layout::SortedByV => vec!["v".to_string()],
                    Layout::ClusteredByV | Layout::Unordered => Vec::new(),
                },
                cluster_by: match layout {
                    Layout::ClusteredByV => vec!["v".to_string()],
                    Layout::SortedByV | Layout::Unordered => Vec::new(),
                },
                deletion_mode,
                inline_max_rows: 0,
                inline_max_bytes: 0,
                inline_max_buffer_bytes: 0,
                compaction_background_interval_ms: 3_600_000,
                target_vortex_file_size_mb: 1,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the table");
    Table {
        name: name.to_string(),
        provider,
        bucket,
        data_prefix,
        data_url,
        keys,
    }
}

impl Table {
    /// The table as a new process opens it from the store alone, after this
    /// one's maintenance has settled.
    async fn reopen(&self) -> CayenneTableProvider {
        self.provider.quiesce().await;
        let catalog: Arc<dyn MetadataCatalog> = Arc::new(open_catalog(&self.bucket).await);
        let ctx = SessionContext::new();
        CayenneTableProviderBuilder::new(catalog, ctx.runtime_env())
            .with_object_store(ObjectStoreConfig {
                url: url::Url::parse(&self.data_url).expect("data url"),
                store: Arc::clone(&self.bucket),
            })
            .with_partition_key(partition_key(self.keys))
            .open(&self.name)
            .await
            .expect("reopen the table")
    }

    async fn files(&self) -> Vec<String> {
        self.provider
            .list_snapshot_files_with_sizes(&self.provider.get_current_snapshot_id())
            .await
            .expect("list the current snapshot")
            .into_iter()
            .map(|(name, _)| name)
            .collect()
    }

    /// Insert `ids`, then run small-file passes until one declines.
    async fn insert_and_settle(&self, ids: &[i64]) {
        insert_batch(&self.provider, rows(ids)).await;
        self.settle().await;
    }

    async fn settle(&self) {
        self.provider
            .drain_in_flight_maintenance()
            .await
            .expect("drain the write's maintenance");
        while self
            .provider
            .compact_current_snapshot_small_files()
            .await
            .expect("the pass runs")
        {
            self.provider
                .drain_in_flight_maintenance()
                .await
                .expect("drain the pass's maintenance");
        }
    }

    /// Column `v` of the file `name`, in the order the file holds its rows.
    async fn values_in_file_order(&self, name: &str) -> Vec<i64> {
        use futures::StreamExt;
        use vortex::VortexSessionDefault;
        use vortex::array::VortexSessionExecute;
        use vortex::arrow::ArrowSessionExt;
        use vortex::file::OpenOptionsSessionExt;
        use vortex_session::VortexSession;

        let prefix = ObjectStorePath::from(self.data_prefix.as_str());
        let mut found = Vec::new();
        let mut listing = self.bucket.list(Some(&prefix));
        while let Some(object) = listing.next().await {
            let object = object.expect("list the data files");
            if object.location.filename() == Some(name) {
                found.push(object.location);
            }
        }
        assert_eq!(found.len(), 1, "one object holds the data file {name}");
        let path = found.remove(0);
        let bytes = self
            .bucket
            .get(&path)
            .await
            .expect("read the data file")
            .bytes()
            .await
            .expect("the data file's bytes");
        let session = VortexSession::default();
        let file = session
            .open_options()
            .open_buffer(bytes.to_vec())
            .expect("open the data file");
        let stream = file
            .scan()
            .expect("scan the data file")
            .into_array_stream()
            .expect("the data file's stream");
        futures::pin_mut!(stream);
        let mut values = Vec::new();
        while let Some(chunk) = stream.next().await {
            let mut ctx = session.create_execution_ctx();
            let arrow_session = ctx.session().clone();
            let arrow = arrow_session
                .arrow()
                .execute_arrow(chunk.expect("a chunk"), None, &mut ctx)
                .expect("decode a chunk");
            let batch = RecordBatch::from(arrow.as_struct().clone());
            values.extend(
                batch
                    .column_by_name("v")
                    .expect("the file holds v")
                    .as_primitive::<arrow::datatypes::Int64Type>()
                    .values()
                    .iter()
                    .copied(),
            );
        }
        values
    }
}

/// A keyed table with an order merges the files of the keys that hold two, and
/// writes the rows it merges in that order.
async fn merges_only_the_keys_that_hold_two_files_in_order(
    name: &str,
    layout: Layout,
    keyed_rows: Rows,
) {
    let table = keyed_table(name, layout, keyed_rows).await;
    let first = every_key();
    table.insert_and_settle(&first).await;
    let before = table.files().await;
    let keys = usize::try_from(KEYS).expect("key count");
    let cfg = table.provider.context.compaction_picker_config();
    let sized = table
        .provider
        .list_snapshot_files_with_sizes(&table.provider.get_current_snapshot_id())
        .await
        .expect("list the current snapshot");
    assert_eq!(
        (
            before.len(),
            table
                .provider
                .pick_small_file_candidates(&sized, &cfg)
                .is_some(),
        ),
        (keys, true),
        "premise: one file per key, whose small files would qualify a pass if they could merge: {sized:?}"
    );

    // Some keys gain a second file.
    let second = more_of(GAINING, ROWS_PER_KEY);
    table.insert_and_settle(&second).await;

    let gaining = usize::try_from(GAINING.end - GAINING.start).expect("gaining keys");
    let after = table.files().await;
    let kept = before.iter().filter(|name| after.contains(name)).count();
    let merged: Vec<&String> = after.iter().filter(|name| !before.contains(name)).collect();
    assert_eq!(
        (
            table.provider.last_small_file_compact_path(),
            after.len(),
            kept,
            merged.len(),
        ),
        (
            LastSmallFileCompactPath::Subset,
            keys,
            keys - gaining,
            gaining
        ),
        "the pass merged the gaining keys' files and left the other keys' files where they were: before {before:?}, after {after:?}"
    );
    for name in merged {
        let values = table.values_in_file_order(name).await;
        assert!(
            values.is_sorted(),
            "the merged file {name} holds its rows in the table's order: {values:?}"
        );
    }
    assert_ne!(
        table
            .provider
            .current_sorted_snapshot
            .load_full()
            .as_deref(),
        Some(table.provider.get_current_snapshot_id().as_str()),
        "the snapshot is not marked sorted: its keys' files overlap"
    );

    // Expected rows come from the generated ids, never from the table.
    let mut expected: Vec<i64> = first.into_iter().chain(second).collect();
    expected.sort_unstable();
    assert_eq!(
        scan_sorted_ids(&table.provider).await,
        expected,
        "every row once"
    );
}

#[tokio::test]
async fn a_sorted_keyed_table_merges_only_the_keys_that_hold_two_files_and_keeps_them_sorted() {
    merges_only_the_keys_that_hold_two_files_in_order(
        "sorted_keyed_subset",
        Layout::SortedByV,
        Rows::AppendOnly,
    )
    .await;
}

/// A table with a primary key and the spicepod's sort columns writes its subset
/// merge on one writer, as a table without one does, so each key's file is a
/// sorted run.
#[tokio::test]
async fn a_sorted_keyed_table_with_a_primary_key_keeps_its_merged_files_sorted() {
    merges_only_the_keys_that_hold_two_files_in_order(
        "sorted_keyed_primary_key_subset",
        Layout::SortedByV,
        Rows::PrimaryKey,
    )
    .await;
}

/// A table with a primary key and clustering writes its subset merge under the
/// sized write policy rather than the serial one, and each key's rows must
/// still reach its file in order.
#[tokio::test]
async fn a_clustered_keyed_table_with_a_primary_key_keeps_its_merged_files_clustered() {
    merges_only_the_keys_that_hold_two_files_in_order(
        "clustered_keyed_primary_key_subset",
        Layout::ClusteredByV,
        Rows::PrimaryKey,
    )
    .await;
}

#[tokio::test]
async fn a_clustered_keyed_table_merges_only_the_keys_that_hold_two_files_and_keeps_them_clustered()
{
    merges_only_the_keys_that_hold_two_files_in_order(
        "clustered_keyed_subset",
        Layout::ClusteredByV,
        Rows::AppendOnly,
    )
    .await;
}

/// Other keys' lone files never qualify a pass. A table keyed by time holds one
/// in each closed hour; counted, they would keep the Small tier qualified, and
/// each write to the current hour would merge its new file into the file the
/// last pass wrote.
#[tokio::test]
async fn other_keys_lone_files_never_qualify_a_pass() {
    const WRITES: i64 = 4;
    let table = keyed_table(
        "lone_files_qualify_nothing",
        Layout::Unordered,
        Rows::AppendOnly,
    )
    .await;
    let first = every_key();
    table.insert_and_settle(&first).await;
    let before = table.files().await;
    let keys = usize::try_from(KEYS).expect("key count");
    assert_eq!(
        (before.len(), keys >= files_that_qualify(&table.provider)),
        (keys, true),
        "premise: one file per key, enough to qualify a pass if they could merge"
    );

    // Key 0 gains a file with each write.
    let mut expected = first;
    for write in 0..WRITES {
        let ids: Vec<i64> = (0..50)
            .map(|i| 20_000_000 + (write * 50 + i) * KEYS)
            .collect();
        table.insert_and_settle(&ids).await;
        expected.extend(ids);
    }
    let after = table.files().await;
    assert_eq!(
        (after.len(), before.iter().all(|name| after.contains(name))),
        (keys + usize::try_from(WRITES).expect("writes"), true),
        "no pass merged key 0's files: before {before:?}, after {after:?}"
    );

    // Expected rows come from the generated ids, never from the table.
    expected.sort_unstable();
    assert_eq!(
        scan_sorted_ids(&table.provider).await,
        expected,
        "every row once"
    );
}

#[tokio::test]
async fn a_keyed_table_that_must_rewrite_whole_counts_only_the_files_that_can_merge() {
    let table = keyed_table(
        "position_deletes_keyed",
        Layout::Unordered,
        Rows::AppendOnly,
    )
    .await;
    let first = every_key();
    table.insert_and_settle(&first).await;
    let ctx = SessionContext::new();
    let deleted = 0_i64;
    let delete = table
        .provider
        .delete_from(
            &ctx.state(),
            vec![datafusion_expr::col("id").eq(datafusion_expr::lit(deleted))],
        )
        .await
        .expect("plan the delete");
    datafusion::physical_plan::collect(delete, ctx.task_ctx())
        .await
        .expect("run the delete");
    // While the deletion vector is pending, every small-file pass rewrites the table
    // whole, as on a table whose position deletes close the subset rewrite
    // ([`CayenneTableProvider::subset_rewrite_closed_by_position_deletes`]).
    table
        .provider
        .test_subset_rewrite_closed
        .store(true, Ordering::Release);
    let qualify = files_that_qualify(&table.provider);
    let keys = usize::try_from(KEYS).expect("key count");
    let before = table.files().await;
    assert_eq!(
        (
            before.len(),
            keys >= qualify,
            table.provider.has_rows_hidden_from_file_statistics(),
            table.provider.subset_rewrite_closed_by_position_deletes(),
        ),
        (keys, true, true, true),
        "premise: one file per key, enough to qualify a pass, and a delete scoped to a file, which only the full rewrite folds"
    );

    // One key gains a second file: two files can merge, fewer than qualify a pass.
    let second = more_of(0..1, ROWS_PER_KEY);
    table.insert_and_settle(&second).await;
    let after_one = table.files().await;
    assert!(
        before.iter().all(|name| after_one.contains(name)) && after_one.len() == keys + 1,
        "two files that can merge do not rewrite the table: before {before:?}, after {after_one:?}"
    );

    // Enough keys gain a second file that the files that can merge qualify a
    // pass: the full rewrite runs and merges them.
    let gaining = i64::try_from(qualify / 2).expect("qualifying files");
    let third = more_of(1..gaining, ROWS_PER_KEY);
    table.insert_and_settle(&third).await;
    let after = table.files().await;
    assert_eq!(
        (table.provider.last_small_file_compact_path(), after.len()),
        (LastSmallFileCompactPath::Full, keys),
        "the files that can merge qualified a pass, so the full rewrite merged them: {after:?}"
    );

    let mut expected: Vec<i64> = first
        .into_iter()
        .chain(second)
        .chain(third)
        .filter(|id| *id != deleted)
        .collect();
    expected.sort_unstable();
    assert_eq!(
        scan_sorted_ids(&table.provider).await,
        expected,
        "every row once, the deleted one gone"
    );
}

/// A keyed table with no primary key holds position deletes the subset rewrite
/// can retire: the pass merges the files of the keys that hold two, takes in
/// the file a deletion vector names though its key holds one file, drops the
/// deleted row from it, and retires the vector with its commit. Every other
/// key's file stays where it was, and a reopen reads the same rows with no
/// vector left.
#[tokio::test]
async fn a_keyed_table_without_a_primary_key_retires_a_position_delete_with_its_subset_merge() {
    let table = keyed_table(
        "position_deletes_subset",
        Layout::Unordered,
        Rows::AppendOnly,
    )
    .await;
    let first = every_key();
    table.insert_and_settle(&first).await;
    let ctx = SessionContext::new();
    // Key 5 holds one file, which no merge would pick for its key.
    let deleted = 5_i64;
    let delete = table
        .provider
        .delete_from(
            &ctx.state(),
            vec![datafusion_expr::col("id").eq(datafusion_expr::lit(deleted))],
        )
        .await
        .expect("plan the delete");
    datafusion::physical_plan::collect(delete, ctx.task_ctx())
        .await
        .expect("run the delete");
    let keys = usize::try_from(KEYS).expect("key count");
    let before = table.files().await;
    let vectors = table
        .provider
        .pk_deletion_strategy()
        .position_cache()
        .load()
        .len();
    assert_eq!(
        (
            before.len(),
            vectors,
            GAINING.contains(&deleted),
            table.provider.subset_rewrite_closed_by_position_deletes()
                || table.provider.subset_rewrite_breaks_the_table_order(),
        ),
        (keys, 1, false, false),
        "premise: one file per key, one deletion vector on a key that gains no file, and nothing that forces the full rewrite"
    );

    // Some keys gain a second file.
    let second = more_of(GAINING, ROWS_PER_KEY);
    table.insert_and_settle(&second).await;
    let gaining = usize::try_from(GAINING.end - GAINING.start).expect("gaining keys");
    let after = table.files().await;
    let kept = before.iter().filter(|name| after.contains(name)).count();
    let written = after.iter().filter(|name| !before.contains(name)).count();
    assert_eq!(
        (
            table.provider.last_small_file_compact_path(),
            after.len(),
            kept,
            written,
        ),
        (
            LastSmallFileCompactPath::Subset,
            keys,
            keys - gaining - 1,
            gaining + 1
        ),
        "the pass merged the gaining keys' files, re-encoded key 5's file and left every other file: before {before:?}, after {after:?}"
    );
    assert!(
        table
            .provider
            .pk_deletion_strategy()
            .position_cache()
            .load()
            .is_empty(),
        "the subset commit retired the vector"
    );

    // Expected rows come from the generated ids, never from the table.
    let mut expected: Vec<i64> = first
        .into_iter()
        .chain(second)
        .filter(|id| *id != deleted)
        .collect();
    expected.sort_unstable();
    assert_eq!(
        scan_sorted_ids(&table.provider).await,
        expected,
        "every row once, the deleted one gone"
    );
    let reopened = table.reopen().await;
    assert_eq!(
        (
            scan_sorted_ids(&reopened).await,
            reopened
                .pk_deletion_strategy()
                .position_cache()
                .load()
                .len(),
        ),
        (expected, 0),
        "the reopened table reads the same rows and holds no vector"
    );
}

/// In the object-native location a carried file keeps its key, and so does its
/// position delete. Deletes keep landing on key 5's file, as retention's do on the
/// oldest files, so its vector has not settled: a pass merges the gaining keys' two
/// files each and carries key 5's file with its deletes. The catalog rows stay as
/// they were, and a reopen reads the same rows and the same vector.
#[tokio::test]
async fn a_keyed_table_without_a_primary_key_carries_an_unsettled_position_delete_past_its_subset_merge()
 {
    let table = keyed_table(
        "position_deletes_carried",
        Layout::Unordered,
        Rows::AppendOnly,
    )
    .await;
    table
        .provider
        .test_periodic_trigger
        .store(true, Ordering::Release);
    *table.provider.test_position_delete_settle_time.lock() =
        Some(std::time::Duration::from_secs(3_600));
    let first = every_key();
    table.insert_and_settle(&first).await;
    let ctx = SessionContext::new();
    // Two ids of key 5, deleted one after the other, with a pick seeing the vector
    // between them.
    let deleted = [5_i64, 5 + KEYS];
    let delete_id = |id: i64| {
        let provider = table.provider.clone_for_write();
        let ctx = ctx.clone();
        async move {
            let delete = provider
                .delete_from(
                    &ctx.state(),
                    vec![datafusion_expr::col("id").eq(datafusion_expr::lit(id))],
                )
                .await
                .expect("plan the delete");
            datafusion::physical_plan::collect(delete, ctx.task_ctx())
                .await
                .expect("run the delete");
        }
    };
    delete_id(deleted[0]).await;
    // A pick sees the first delete's vector before the second lands, so the second
    // changes it.
    table.provider.unsettled_position_deleted_files_now();
    delete_id(deleted[1]).await;
    let keys = usize::try_from(KEYS).expect("key count");
    let before = table.files().await;
    let rows_before = table
        .provider
        .catalog()
        .get_table_delete_files(&table.provider.table_metadata.table_id)
        .await
        .expect("read the delete rows");
    assert_eq!(
        (before.len(), rows_before.is_empty()),
        (keys, false),
        "premise: one file per key, and the deletes' rows"
    );

    // Some keys gain a second file; key 5 is not among them.
    let second = more_of(GAINING, ROWS_PER_KEY);
    table.insert_and_settle(&second).await;
    let gaining = usize::try_from(GAINING.end - GAINING.start).expect("gaining keys");
    let after = table.files().await;
    let kept = before.iter().filter(|name| after.contains(name)).count();
    let written = after.iter().filter(|name| !before.contains(name)).count();
    assert_eq!(
        (
            table.provider.last_small_file_compact_path(),
            after.len(),
            kept,
            written,
        ),
        (
            LastSmallFileCompactPath::Subset,
            keys,
            keys - gaining,
            gaining
        ),
        "the pass merged the gaining keys' files and left every other file, key 5's among them: before {before:?}, after {after:?}"
    );
    let rows_after = table
        .provider
        .catalog()
        .get_table_delete_files(&table.provider.table_metadata.table_id)
        .await
        .expect("read the delete rows");
    assert_eq!(
        rows_after
            .iter()
            .map(|row| (
                row.delete_file_id.as_str(),
                row.source_data_file_path.as_deref()
            ))
            .collect::<Vec<_>>(),
        rows_before
            .iter()
            .map(|row| (
                row.delete_file_id.as_str(),
                row.source_data_file_path.as_deref()
            ))
            .collect::<Vec<_>>(),
        "the delete rows stay as they were"
    );

    // Expected rows come from the generated ids, never from the table.
    let mut expected: Vec<i64> = first
        .into_iter()
        .chain(second)
        .filter(|id| !deleted.contains(id))
        .collect();
    expected.sort_unstable();
    assert_eq!(
        (
            scan_sorted_ids(&table.provider).await,
            table
                .provider
                .pk_deletion_strategy()
                .position_cache()
                .load()
                .len(),
        ),
        (expected.clone(), 1),
        "every row once, the deleted ones gone, their vector kept"
    );
    let reopened = table.reopen().await;
    assert_eq!(
        (
            scan_sorted_ids(&reopened).await,
            reopened
                .pk_deletion_strategy()
                .position_cache()
                .load()
                .len(),
        ),
        (expected, 1),
        "the reopened table reads the same rows and the same vector"
    );
}

fn nullable_v_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, true),
        Field::new("pad", DataType::Int64, false),
    ]))
}

/// A keyed table sorted by a nullable column, once rewritten whole, holds each
/// key's rows in one file in that order: ascending, NULLs last. Key 1's file
/// ends with its NULL, and its non-NULL value sorts before every value of key
/// 0's file, so the two files do not overlap on their statistics yet are not
/// one run: read one after the other they put key 1's NULL between the values.
/// `ORDER BY` returns the rows in order whether the session groups files by
/// their statistics or not.
#[rstest::rstest]
#[tokio::test]
async fn a_sorted_keyed_table_rewritten_whole_orders_a_keys_nulls_after_every_value(
    #[values(true, false)] group_files_by_statistics: bool,
) {
    let table = keyed_table_of(
        "nullable_sorted",
        Layout::SortedByV,
        Rows::AppendOnly,
        DeletionMode::Key,
        nullable_v_schema(),
        2,
    )
    .await;
    insert_batch(
        &table.provider,
        RecordBatch::try_new(
            nullable_v_schema(),
            vec![
                Arc::new(Int64Array::from(vec![1, 3, 2, 4])),
                Arc::new(Int64Array::from(vec![Some(1), None, Some(2), Some(3)])),
                Arc::new(Int64Array::from(vec![0, 0, 0, 0])),
            ],
        )
        .expect("a batch"),
    )
    .await;
    table
        .provider
        .drain_in_flight_maintenance()
        .await
        .expect("drain the write's maintenance");
    assert!(
        table
            .provider
            .rewrite_current_snapshot_for_compaction()
            .await
            .expect("the full rewrite runs"),
        "the full rewrite commits"
    );
    let files = table.files().await;
    assert_eq!(files.len(), 2, "premise: one file per key: {files:?}");

    let mut config = SessionConfig::new().with_target_partitions(1);
    config
        .options_mut()
        .execution
        .split_file_groups_by_statistics = group_files_by_statistics;
    let ctx = SessionContext::new_with_config(config);
    ctx.register_table("t", Arc::new(table.provider))
        .expect("register the table");
    let batches = ctx
        .sql("SELECT v FROM t ORDER BY v")
        .await
        .expect("plan the query")
        .collect()
        .await
        .expect("run the query");
    let values: Vec<Option<i64>> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .iter()
                .collect::<Vec<_>>()
        })
        .collect();
    // SQL orders ascending with NULLs last.
    assert_eq!(
        values,
        vec![Some(1), Some(2), Some(3), None],
        "ORDER BY v with files grouped by statistics: {group_files_by_statistics}"
    );
}
/// A key's lone file is not one a pick can merge, settled or not, so settled lone
/// files do not make a pass wait for other files' deletes to settle. Each key with two
/// files has a new delete on one of them: no key holds two settled files, so the pass
/// merges among all its files at once, as it does when fewer than two have settled.
#[tokio::test]
async fn settled_lone_files_do_not_hold_back_a_merge_of_keys_whose_deletes_have_not_settled() {
    let table = keyed_table(
        "settled_lone_files_no_deferral",
        Layout::Unordered,
        Rows::AppendOnly,
    )
    .await;
    table
        .provider
        .test_periodic_trigger
        .store(true, Ordering::Release);
    *table.provider.test_position_delete_settle_time.lock() =
        Some(std::time::Duration::from_secs(3_600));
    table.insert_and_settle(&every_key()).await;

    // The gaining keys gain a second file; no write starts a pass.
    table
        .provider
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
    insert_batch(&table.provider, rows(&more_of(GAINING, ROWS_PER_KEY))).await;
    // Id `key` is in each key's first file.
    let ctx = SessionContext::new();
    let delete = table
        .provider
        .delete_from(
            &ctx.state(),
            vec![
                datafusion_expr::col("id")
                    .gt_eq(datafusion_expr::lit(GAINING.start))
                    .and(datafusion_expr::col("id").lt(datafusion_expr::lit(GAINING.end))),
            ],
        )
        .await
        .expect("plan the delete");
    datafusion::physical_plan::collect(delete, ctx.task_ctx())
        .await
        .expect("run the delete");
    table
        .provider
        .flush_pending_maintenance()
        .await
        .expect("the writes' maintenance runs");
    let gaining = usize::try_from(GAINING.end - GAINING.start).expect("gaining keys");
    assert_eq!(
        table
            .provider
            .pk_deletion_strategy()
            .position_cache()
            .load()
            .len(),
        gaining,
        "fixture: a vector on each gaining key's first file"
    );

    let before = table.files().await;
    assert!(
        table
            .provider
            .compact_current_snapshot_small_files()
            .await
            .expect("the pass runs"),
        "the pass commits rather than wait for the deletes to settle"
    );
    let after = table.files().await;
    let replaced = before.iter().filter(|name| !after.contains(name)).count();
    let written = after.iter().filter(|name| !before.contains(name)).count();
    assert_eq!(
        (replaced, written),
        (2 * gaining, gaining),
        "the pass merged the gaining keys' two files each: before {before:?}, after {after:?}"
    );
}

/// A small-file pick chooses among the files whose position deletes have settled
/// first, grouped by key as the picker groups them. Key 0's first file has a new
/// delete, so key 0 holds one settled file and is left whole, rather than that file
/// re-encoded alone; the gaining keys' settled files merge.
#[tokio::test]
async fn a_key_whose_other_file_has_an_unsettled_delete_is_left_whole() {
    let table = keyed_table(
        "unsettled_key_left_whole",
        Layout::Unordered,
        Rows::AppendOnly,
    )
    .await;
    table
        .provider
        .test_periodic_trigger
        .store(true, Ordering::Release);
    *table.provider.test_position_delete_settle_time.lock() =
        Some(std::time::Duration::from_secs(3_600));
    table.insert_and_settle(&every_key()).await;
    let ctx = SessionContext::new();
    let delete = table
        .provider
        .delete_from(
            &ctx.state(),
            vec![datafusion_expr::col("id").eq(datafusion_expr::lit(0_i64))],
        )
        .await
        .expect("plan the delete");
    datafusion::physical_plan::collect(delete, ctx.task_ctx())
        .await
        .expect("run the delete");
    let deleted_from: Vec<String> = table
        .provider
        .pk_deletion_strategy()
        .position_cache()
        .load()
        .keys()
        .map(|location| file_name_of(location).to_string())
        .collect();
    assert_eq!(deleted_from.len(), 1, "fixture: one file holds the delete");

    // Key 0 and the gaining keys gain a second file; no write starts a pass.
    table
        .provider
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
    let second: Vec<i64> = more_of(0..1, ROWS_PER_KEY)
        .into_iter()
        .chain(more_of(GAINING, ROWS_PER_KEY))
        .collect();
    insert_batch(&table.provider, rows(&second)).await;
    table
        .provider
        .flush_pending_maintenance()
        .await
        .expect("the write's maintenance runs");
    let before = table.files().await;
    assert!(
        table
            .provider
            .compact_current_snapshot_small_files()
            .await
            .expect("the pass runs"),
        "the pass commits"
    );
    let gaining = usize::try_from(GAINING.end - GAINING.start).expect("gaining keys");
    let after = table.files().await;
    let replaced = before.iter().filter(|name| !after.contains(name)).count();
    let written = after.iter().filter(|name| !before.contains(name)).count();
    assert_eq!(
        (replaced, written),
        (2 * gaining, gaining),
        "the pass merged the gaining keys' two files each and nothing else: before {before:?}, after {after:?}"
    );
    assert!(
        after
            .iter()
            .any(|name| file_name_of(name) == deleted_from[0]),
        "key 0's file with the delete stays"
    );
}

/// A table whose partitioned writes hold below one key's rows of one run for
/// the keys that find no open file, seeded with as many protected runs as fill
/// a merge tier, each writing every key and starting at a different one, so
/// the runs list their files, and a parallel read meets their keys, in
/// different orders. Returns the table and every id it holds.
async fn table_of_interleaved_runs(name: &str) -> (Table, Vec<i64>) {
    let table = keyed_table(name, Layout::Unordered, Rows::PrimaryKey).await;
    // A key that finds no open file is written out the next time any row
    // arrives for another key.
    table
        .provider
        .test_max_buffered_partition_bytes
        .store(4 * 1024, Ordering::Relaxed);
    let runs = table
        .provider
        .context
        .compaction_trigger_protected_snapshots()
        .max(2);
    let mut expected = Vec::new();
    for run in 0..runs {
        let run_i64 = i64::try_from(run).expect("run index");
        let shift = run_i64 * KEYS / i64::try_from(runs).expect("run count");
        let ids: Vec<i64> = (0..KEYS)
            .map(|slot| (slot + shift) % KEYS)
            .flat_map(|key| {
                (0..ROWS_PER_KEY).map(move |i| 20_000_000 * (run_i64 + 1) + i * KEYS + key)
            })
            .collect();
        expected.extend_from_slice(&ids);
        let sequence = table
            .provider
            .reserve_sequences_local(1)
            .await
            .expect("a sequence for the run");
        table
            .provider
            .seed_protected_snapshot_at_sequence(single_batch_stream(rows(&ids)), sequence, 1, None)
            .await
            .expect("seed a protected run");
    }
    assert_eq!(
        protected_runs(&table.provider).len(),
        runs,
        "premise: one protected run per seed"
    );
    expected.sort_unstable();
    (table, expected)
}

fn protected_runs(provider: &CayenneTableProvider) -> Vec<String> {
    provider
        .protected_snapshots
        .load()
        .keys()
        .cloned()
        .collect()
}

/// Asserts the protected run `run` holds one file per key.
async fn assert_one_file_per_key(provider: &CayenneTableProvider, run: &str) {
    let files = provider
        .list_snapshot_files_with_sizes(run)
        .await
        .expect("list the rewritten run");
    assert_eq!(
        files.len(),
        usize::try_from(KEYS).expect("key count"),
        "one file per key, each below the target size"
    );
}

/// A merge of protected runs that together hold more keys than its write keeps
/// files open writes each key once. Read in parallel, the runs interleave every
/// key they hold, and once the rows held for keys with no open file pass the
/// write's bound, each key would land as a file per visit: the merge would
/// leave more files than it read, the fan-out it exists to collapse.
#[tokio::test]
async fn a_protected_merge_across_more_keys_than_open_files_writes_each_key_once() {
    let (table, expected) = table_of_interleaved_runs("protected_merge_key_groups").await;
    assert!(
        table
            .provider
            .compact_protected_snapshots_subset(usize::MAX)
            .await
            .expect("the merge runs"),
        "premise: the runs fill a tier, so the merge commits"
    );
    let merged = protected_runs(&table.provider);
    assert_eq!(
        merged.len(),
        1,
        "the merge folded every run into one: {merged:?}"
    );
    assert_one_file_per_key(&table.provider, &merged[0]).await;
    assert_eq!(
        scan_sorted_ids(&table.provider).await,
        expected,
        "every row once"
    );
}

/// A seq-prefix bake that re-encodes runs holding more keys than its write
/// keeps files open writes each key once, as the merge does.
#[tokio::test]
async fn a_bake_across_more_keys_than_open_files_writes_each_key_once() {
    let (table, expected) = table_of_interleaved_runs("bake_key_groups").await;
    // Re-encode every file, as a bake of a table in the object-native location
    // always does.
    table.provider.test_bake_files.lock().rewrite_all = true;
    let before = protected_runs(&table.provider);
    assert!(
        table
            .provider
            .bake_seq_prefix_protected_snapshots()
            .await
            .expect("the bake runs"),
        "premise: the older runs form a prefix the bake commits"
    );
    let baked: Vec<String> = protected_runs(&table.provider)
        .into_iter()
        .filter(|run| !before.contains(run))
        .collect();
    assert_eq!(baked.len(), 1, "the bake wrote one run: {baked:?}");
    assert_one_file_per_key(&table.provider, &baked[0]).await;
    assert_eq!(
        scan_sorted_ids(&table.provider).await,
        expected,
        "every row once"
    );
}
