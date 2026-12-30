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
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        native.datasets_prefix(),
        new_dataset_folder(name)
    );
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
    let data_url = provider.table_path_str().to_string();
    let data_prefix = data_url
        .strip_prefix("s3://bucket/")
        .expect("the data url is in the bucket")
        .to_string();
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

/// The merge groups a test asks a pass for.
#[derive(Clone, Copy)]
enum MergeGroups {
    /// The process's own choice.
    Default,
    /// `asked` groups, of which the pass merged in `merged_in`.
    Asked { asked: usize, merged_in: usize },
}

/// A keyed table with an order merges the files of the keys that hold two, and
/// writes the rows it merges in that order.
async fn merges_only_the_keys_that_hold_two_files_in_order(
    name: &str,
    layout: Layout,
    keyed_rows: Rows,
    merge_groups: MergeGroups,
) {
    let table = keyed_table(name, layout, keyed_rows).await;
    if let MergeGroups::Asked { asked, .. } = merge_groups {
        table
            .provider
            .test_merge_groups
            .store(asked, Ordering::Release);
    }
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
    let snapshot_before = table.provider.get_current_snapshot_id();
    let second = more_of(GAINING, ROWS_PER_KEY);
    table.insert_and_settle(&second).await;
    if matches!(keyed_rows, Rows::AppendOnly) {
        assert_eq!(
            table.provider.get_current_snapshot_id(),
            snapshot_before,
            "a table without a primary key commits its pass, every merge group's files in one record, in place in the current snapshot"
        );
    }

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
    if let MergeGroups::Asked { asked, merged_in } = merge_groups {
        assert_eq!(
            table
                .provider
                .test_last_merge_group_count
                .load(Ordering::Acquire),
            merged_in,
            "asked for {asked} merge groups; the file counts above show no key's files were split between groups"
        );
    }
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
        MergeGroups::Default,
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
        MergeGroups::Default,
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
        MergeGroups::Default,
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
        MergeGroups::Default,
    )
    .await;
}

/// A partitioned table's pass is split into merge groups by key: each gaining
/// key's two files go to one group, so every key still ends with one file, in
/// order.
#[tokio::test]
async fn a_sorted_keyed_table_asked_for_merge_groups_splits_its_pass_by_key() {
    merges_only_the_keys_that_hold_two_files_in_order(
        "sorted_keyed_subset_grouped",
        Layout::SortedByV,
        Rows::AppendOnly,
        MergeGroups::Asked {
            asked: 3,
            merged_in: 3,
        },
    )
    .await;
}

/// A sorted keyed table with a primary key splits its pass by key too: each key
/// ends with one file, in order, and every row once.
#[tokio::test]
async fn a_sorted_keyed_table_with_a_primary_key_asked_for_merge_groups_splits_its_pass_by_key() {
    merges_only_the_keys_that_hold_two_files_in_order(
        "sorted_keyed_primary_key_subset_grouped",
        Layout::SortedByV,
        Rows::PrimaryKey,
        MergeGroups::Asked {
            asked: 3,
            merged_in: 3,
        },
    )
    .await;
}

/// A clustered table's merge sorts each key's rows, so asked to split its pass
/// into merge groups, whose sorts would each size themselves to the same free
/// memory, it merges as one group: each key still ends with one file in order.
#[tokio::test]
async fn a_clustered_keyed_table_asked_for_merge_groups_merges_as_one_group() {
    merges_only_the_keys_that_hold_two_files_in_order(
        "clustered_keyed_subset_grouped",
        Layout::ClusteredByV,
        Rows::AppendOnly,
        MergeGroups::Asked {
            asked: 3,
            merged_in: 1,
        },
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

/// A table whose partitioned writes hold below one key's rows of one run for
/// the keys that find no open file, seeded with as many protected runs as fill
/// a merge tier, each writing every key and starting at a different one, so
/// the runs list their files, and a parallel read meets their keys, in
/// different orders. Returns the table and every id it holds.
async fn table_of_interleaved_runs(name: &str) -> (Table, Vec<i64>) {
    table_of_interleaved_runs_of(name, Layout::Unordered, KEYS).await
}

/// [`table_of_interleaved_runs`] for a table in `layout`, keyed by `id % keys`.
async fn table_of_interleaved_runs_of(name: &str, layout: Layout, keys: i64) -> (Table, Vec<i64>) {
    let table = keyed_table_of(
        name,
        layout,
        Rows::PrimaryKey,
        DeletionMode::Key,
        schema(),
        keys,
    )
    .await;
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

/// A pass that rewrites protected runs.
#[derive(Clone, Copy, Debug)]
enum ProtectedPass {
    Merge,
    Bake,
}

/// A partitioned table's protected runs get no rewrite but the merge and the
/// bake, so those must write each key's rows in the table's clustering order,
/// or a filter on the clustering column decodes every zone of every file it
/// opens. Run over more keys than the write keeps files open, the pass reads a
/// group of keys at a time; over one key, it reads every input at once.
#[rstest::rstest]
#[case::merge_by_key_group(ProtectedPass::Merge, KEYS)]
#[case::merge_in_one_read(ProtectedPass::Merge, 1)]
#[case::bake_by_key_group(ProtectedPass::Bake, KEYS)]
#[case::bake_in_one_read(ProtectedPass::Bake, 1)]
#[tokio::test]
async fn a_clustered_tables_protected_rewrites_write_each_file_in_order(
    #[case] pass: ProtectedPass,
    #[case] keys: i64,
) {
    let name = format!("clustered_protected_{pass:?}_{keys}").to_lowercase();
    let (table, expected) = table_of_interleaved_runs_of(&name, Layout::ClusteredByV, keys).await;
    let before = protected_runs(&table.provider);
    let committed = match pass {
        ProtectedPass::Merge => table
            .provider
            .compact_protected_snapshots_subset(usize::MAX)
            .await
            .expect("the merge runs"),
        ProtectedPass::Bake => {
            // Re-encode every file, as a bake of a table in the object-native
            // location always does.
            table.provider.test_bake_files.lock().rewrite_all = true;
            table
                .provider
                .bake_seq_prefix_protected_snapshots()
                .await
                .expect("the bake runs")
        }
    };
    assert!(committed, "premise: the {pass:?} commits");
    let written: Vec<String> = protected_runs(&table.provider)
        .into_iter()
        .filter(|run| !before.contains(run))
        .collect();
    assert_eq!(written.len(), 1, "the {pass:?} wrote one run: {written:?}");
    let files = table
        .provider
        .list_snapshot_files_with_sizes(&written[0])
        .await
        .expect("list the rewritten run");
    // Each key's rows reach at least one file; one key's rows of every run
    // pass the 1 MiB target and roll into several, each its own run of the order.
    assert!(
        files.len() >= usize::try_from(keys).expect("key count"),
        "premise: every key has a file: {files:?}"
    );
    for (file, _) in &files {
        let values = table.values_in_file_order(file).await;
        assert!(
            values.is_sorted(),
            "the {pass:?} wrote {file} in the table's clustering order: {values:?}"
        );
    }
    // Expected rows come from the generated ids, never from the table.
    assert_eq!(
        scan_sorted_ids(&table.provider).await,
        expected,
        "every row once"
    );
}

/// How many files each partition key holds in `provider`'s current snapshot,
/// in key order.
async fn files_per_key(provider: &CayenneTableProvider) -> Vec<usize> {
    let mut by_key: std::collections::BTreeMap<Vec<String>, usize> =
        std::collections::BTreeMap::new();
    for (_, key) in provider
        .snapshot_file_partition_tags(&provider.get_current_snapshot_id())
        .await
        .expect("the snapshot's partition keys")
    {
        *by_key.entry(key).or_default() += 1;
    }
    by_key.into_values().collect()
}

/// A key that holds more than one merge group's share of a pass is cut into
/// parts, each merged on its own writer, side by side with the others, into the
/// same key: the key ends with one file per part, and every row once.
#[tokio::test]
async fn a_key_larger_than_a_merge_groups_share_is_cut_into_parts() {
    let table = keyed_table_of(
        "keyed_subset_key_cut_into_parts",
        Layout::Unordered,
        Rows::AppendOnly,
        DeletionMode::Key,
        schema(),
        2,
    )
    .await;
    table.provider.test_merge_groups.store(3, Ordering::Release);
    // Key 0 (even ids) gains one small file per write; key 1 holds one file.
    let other: Vec<i64> = (0..ROWS_PER_KEY).map(|i| 2 * i + 1).collect();
    table.insert_and_settle(&other).await;
    // Six files or more allow three groups of two.
    let writes = i64::try_from(files_that_qualify(&table.provider).max(6)).expect("write count");
    // The maintenance a write asks for would merge the files so far.
    let held = table.provider.hold_compaction().await;
    let mut expected = other.clone();
    for write in 0..writes {
        let ids: Vec<i64> = (0..ROWS_PER_KEY)
            .map(|i| 2 * (1_000_000 + write * ROWS_PER_KEY + i))
            .collect();
        insert_batch(&table.provider, rows(&ids)).await;
        expected.extend(ids);
    }
    let before = files_per_key(&table.provider).await;
    assert_eq!(
        before,
        vec![usize::try_from(writes).expect("writes"), 1],
        "premise: key 0 holds one file per write and key 1 one file: {before:?}"
    );
    let snapshot_before = table.provider.get_current_snapshot_id();

    drop(held);
    table.settle().await;

    assert_eq!(
        table.provider.get_current_snapshot_id(),
        snapshot_before,
        "the pass committed its three groups' files in one record, in place in the current snapshot"
    );

    assert_eq!(
        (
            table
                .provider
                .test_last_merge_group_count
                .load(Ordering::Acquire),
            files_per_key(&table.provider).await,
        ),
        (3, vec![3, 1]),
        "the pass cut key 0 into three parts, one file each, and left key 1's file"
    );
    expected.sort_unstable();
    assert_eq!(
        scan_sorted_ids(&table.provider).await,
        expected,
        "every row once"
    );
}

/// A file that merges wrote back and that sits out picks counts for nothing in
/// its key: the file beside it is a lone file, so the pass takes the other key's
/// files alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_written_back_leaves_its_neighbour_a_lone_file_of_the_key() {
    /// Rows of each key in a write, at 24 bytes a row one file of the Mid tier.
    const ROWS: i64 = 15_000;
    let table = keyed_table_of(
        "written_back_keyed",
        Layout::Unordered,
        Rows::AppendOnly,
        DeletionMode::Key,
        schema(),
        2,
    )
    .await;
    let provider = &table.provider;
    let held = provider.hold_compaction().await;
    for write in 0..3 {
        let ids: Vec<i64> = (write * 2 * ROWS..(write + 1) * 2 * ROWS).collect();
        insert_batch(provider, rows(&ids)).await;
    }
    let snapshot = provider.get_current_snapshot_id();
    let files = provider
        .list_snapshot_files_with_sizes(&snapshot)
        .await
        .expect("list the files");
    let cfg = crate::provider::compaction::CompactionPickerConfig::new(2, 8, 1 << 20);
    let tags = provider
        .snapshot_file_partition_tags(&snapshot)
        .await
        .expect("the files' keys");
    let (first, second): (Vec<&str>, Vec<&str>) = files
        .iter()
        .map(|(name, _)| name.as_str())
        .partition(|name| tags[*name] == tags[&files[0].0]);
    let mid = super::super::mid_file_names(&files, &cfg.tiers);
    assert_eq!(
        (first.len(), second.len(), mid.len()),
        (3, 3, 6),
        "{files:?}"
    );

    let pick = async |offered: &[(String, u64)]| {
        let (_, candidate) = provider
            .small_file_merge_set(&snapshot, offered, &cfg)
            .await
            .expect("pick")
            .expect("a key's files qualify");
        let mut paths: Vec<String> = candidate.paths.iter().map(ToString::to_string).collect();
        paths.sort_unstable();
        paths
    };
    assert_eq!(
        pick(&files).await.len(),
        6,
        "without a wait both keys merge"
    );
    provider.returned_files.lock().record_merge(
        [("read", (1, 1)), ("too", (2, 2))],
        [(first[0], (1, 1)), (first[1], (2, 2))],
    );
    let offered = provider.files_offered_to_pick(&files, &mid);
    assert_eq!(offered.len(), 4);
    assert_eq!(pick(&offered).await, second);
    drop(held);
}
