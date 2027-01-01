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
    /// Clustering on one column sorts by it.
    ClusteredByV,
    /// A curve over two columns, which is neither column's order.
    ClusteredByVAndId,
    /// Clustering on one nullable float column with a mixed-case name.
    ClusteredByReading,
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
    let env = SessionContext::new().runtime_env();
    keyed_table_in(env, name, layout, keyed_rows, deletion_mode, schema, keys).await
}

/// [`keyed_table_of`] in the runtime `env`.
async fn keyed_table_in(
    env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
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
    let provider = CayenneTableProviderBuilder::new(Arc::clone(&catalog), env)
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
                    Layout::ClusteredByV
                    | Layout::ClusteredByVAndId
                    | Layout::ClusteredByReading
                    | Layout::Unordered => Vec::new(),
                },
                cluster_by: match layout {
                    Layout::ClusteredByV => vec!["v".to_string()],
                    Layout::ClusteredByVAndId => vec!["v".to_string(), "id".to_string()],
                    Layout::ClusteredByReading => vec!["Reading".to_string()],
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
        self.reopen_with(None).await
    }

    /// As [`Self::reopen`], with the context the runtime supplies, if any.
    async fn reopen_with(&self, context: Option<Arc<CayenneContext>>) -> CayenneTableProvider {
        self.provider.quiesce().await;
        let catalog: Arc<dyn MetadataCatalog> = Arc::new(open_catalog(&self.bucket).await);
        let ctx = SessionContext::new();
        let mut builder = CayenneTableProviderBuilder::new(catalog, ctx.runtime_env());
        if let Some(context) = context {
            builder = builder.with_context(context);
        }
        builder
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

    /// Stage `ids` as one batch, commit it, and return the files it wrote.
    async fn stage(&self, ids: &[i64]) -> Vec<String> {
        self.stage_batch(rows(ids)).await
    }

    async fn stage_batch(&self, batch: RecordBatch) -> Vec<String> {
        use crate::provider::staged_files::StagedBatchId;

        let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            batch.schema(),
            futures::stream::iter(vec![Ok(batch)]),
        ));
        let id = StagedBatchId {
            slice: uuid::Uuid::now_v7().to_string(),
            number: 1,
        };
        let staged = self
            .provider
            .stage_append_files(stream, id)
            .await
            .expect("stage the batch");
        let files = staged.files.iter().map(|file| file.name.clone()).collect();
        self.provider
            .commit_staged_files(staged)
            .await
            .expect("commit the batch");
        files
    }

    /// Insert `ids`, then run small-file passes until one declines.
    async fn insert_and_settle(&self, ids: &[i64]) {
        insert_batch(&self.provider, rows(ids)).await;
        self.settle().await;
    }

    async fn write_and_settle(&self, ids: &[i64], writes: Writes) {
        match writes {
            Writes::Inserted => insert_batch(&self.provider, rows(ids)).await,
            Writes::Staged => {
                self.stage(ids).await;
            }
        }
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
        self.column_in_file_order(name, "v")
            .await
            .iter()
            .flat_map(|values| {
                values
                    .as_primitive::<arrow::datatypes::Int64Type>()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    /// The chunks of `column` in the file `name`, in the order the file holds
    /// its rows.
    async fn column_in_file_order(&self, name: &str, column: &str) -> Vec<ArrayRef> {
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
            values.push(Arc::clone(
                batch
                    .column_by_name(column)
                    .expect("the file holds the column"),
            ));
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

/// How a test writes its rows.
#[derive(Clone, Copy)]
enum Writes {
    Inserted,
    Staged,
}

/// A keyed table with an order merges the files of the keys that hold two, and
/// writes the rows it merges in that order.
async fn merges_only_the_keys_that_hold_two_files_in_order(
    name: &str,
    layout: Layout,
    keyed_rows: Rows,
    merge_groups: MergeGroups,
) {
    merges_only_the_keys_that_hold_two_written_files_in_order(
        name,
        layout,
        keyed_rows,
        merge_groups,
        [Writes::Inserted, Writes::Inserted],
    )
    .await;
}

/// As [`merges_only_the_keys_that_hold_two_files_in_order`], for a first and a
/// second write made as `writes` says.
async fn merges_only_the_keys_that_hold_two_written_files_in_order(
    name: &str,
    layout: Layout,
    keyed_rows: Rows,
    merge_groups: MergeGroups,
    writes: [Writes; 2],
) {
    let table = keyed_table(name, layout, keyed_rows).await;
    if let MergeGroups::Asked { asked, .. } = merge_groups {
        table
            .provider
            .test_merge_groups
            .store(asked, Ordering::Release);
    }
    let first = every_key();
    table.write_and_settle(&first, writes[0]).await;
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
    table.write_and_settle(&second, writes[1]).await;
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
        assert_eq!(
            values.is_sorted(),
            !matches!(layout, Layout::ClusteredByVAndId),
            "the merged file {name} holds its rows in v order, unless they follow a curve: {values:?}"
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

/// A table clustered on two columns sorts each key's rows, so asked to split its
/// pass into merge groups, whose sorts would each size themselves to the same
/// free memory, it merges as one group: each key still ends with one file.
#[tokio::test]
async fn a_curve_clustered_keyed_table_asked_for_merge_groups_merges_as_one_group() {
    merges_only_the_keys_that_hold_two_files_in_order(
        "curve_clustered_keyed_subset_grouped",
        Layout::ClusteredByVAndId,
        Rows::AppendOnly,
        MergeGroups::Asked {
            asked: 3,
            merged_in: 1,
        },
    )
    .await;
}

/// A table clustered on one column merges its sorted files as runs, so a pass
/// over small writes, staged or inserted, splits by key as a sorted table's does.
/// An insert into an empty table is a load, whose files record no order, so a
/// pass that takes any of them sorts, in one group.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyed_table_clustered_on_one_column_splits_a_pass_over_sorted_files_by_key() {
    for (name, writes, merged_in) in [
        (
            "clustered_keyed_staged",
            [Writes::Staged, Writes::Staged],
            3,
        ),
        (
            "clustered_keyed_staged_then_inserted",
            [Writes::Staged, Writes::Inserted],
            3,
        ),
        (
            "clustered_keyed_loaded_then_inserted",
            [Writes::Inserted, Writes::Inserted],
            1,
        ),
        (
            "clustered_keyed_loaded_then_staged",
            [Writes::Inserted, Writes::Staged],
            1,
        ),
    ] {
        merges_only_the_keys_that_hold_two_written_files_in_order(
            name,
            Layout::ClusteredByV,
            Rows::AppendOnly,
            MergeGroups::Asked {
                asked: 3,
                merged_in,
            },
            writes,
        )
        .await;
    }
}

/// Clustering on one column is that column's sort order, unless its name has
/// spaces around it, which a sort entry would drop. More columns keep their
/// curve. The primary key keeps its inferred order either way.
#[test]
fn one_cluster_column_is_the_sort_order() {
    let names = |columns: &[&str]| columns.iter().map(ToString::to_string).collect::<Vec<_>>();
    for (cluster_by, sort_columns, clustered_by) in [
        (names(&["v"]), names(&["v"]), names(&[])),
        (names(&[" v "]), names(&["id"]), names(&[" v "])),
        (names(&["v", "id"]), names(&["id"]), names(&["v", "id"])),
        (names(&[]), names(&["id"]), names(&[])),
    ] {
        let context = CayenneContext::new(
            &VortexConfig {
                cluster_by: cluster_by.clone(),
                sort_columns: names(&["id"]),
                sort_columns_origin: crate::metadata::SortColumnsOrigin::Inferred,
                ..VortexConfig::default()
            },
            SessionContext::new().runtime_env(),
            "one_cluster_column",
        );
        assert_eq!(
            (
                context.sort_columns(),
                context.cluster_by(),
                context.key_order(),
                context.sort_columns_are_authoritative(),
            ),
            (
                sort_columns.as_slice(),
                clustered_by.as_slice(),
                names(&["id"]).as_slice(),
                cluster_by == names(&["v"]),
            ),
            "cluster_by {cluster_by:?}"
        );
    }
}

/// A primary key's shard key keeps the order schema inference gave its columns
/// on a table clustered on another column.
#[tokio::test]
async fn a_clustered_tables_shard_key_keeps_the_inferred_key_order() {
    let (provider, _dir) = create_cayenne_table_with_config(
        "clustered_shard_key",
        schema(),
        VortexConfig {
            cluster_by: vec!["pad".to_string()],
            sort_columns: vec!["v".to_string(), "id".to_string()],
            sort_columns_origin: crate::metadata::SortColumnsOrigin::Inferred,
            ..VortexConfig::default()
        },
        vec!["id".to_string(), "v".to_string()],
        SessionContext::new().runtime_env(),
    )
    .await;
    assert_eq!(provider.resolved_shard_key_columns(), ["v", "id"]);
}

/// The plan a whole-table rewrite of `provider` runs now.
async fn whole_rewrite_plan(provider: &CayenneTableProvider) -> String {
    let ctx = provider.create_compaction_session_context();
    let (view, _, _) = provider
        .rewrite_scan_view(&ctx, false)
        .await
        .expect("capture the table");
    let scan = provider
        .rewrite_plan_from_view(&ctx, view, true)
        .await
        .expect("plan the scan");
    let plan = provider
        .order_rewrite_plan(
            scan,
            &RewriteOrder::Sorted(provider.effective_sort_columns_for_rewrite()),
            &ctx.task_ctx(),
        )
        .expect("order the scan");
    datafusion::physical_plan::displayable(plan.as_ref())
        .indent(false)
        .to_string()
}

async fn delete_ids(provider: &CayenneTableProvider, ids: &[i64]) {
    let ctx = SessionContext::new();
    let delete = provider
        .delete_from(
            &ctx.state(),
            vec![datafusion_expr::col("id").in_list(
                ids.iter().map(|id| datafusion_expr::lit(*id)).collect(),
                false,
            )],
        )
        .await
        .expect("plan the delete");
    datafusion::physical_plan::collect(delete, ctx.task_ctx())
        .await
        .expect("run the delete");
}

/// An unpartitioned table clustered on one column keeps one sequence of files in
/// that column's order, so its compaction rewrites it whole. The rewrite merges
/// the sorted files the writes and the last rewrite left, with rows deleted and,
/// under a primary key, with newer rows in protected snapshots.
#[rstest::rstest]
#[case::append_only(Rows::AppendOnly, 0)]
#[case::primary_key(Rows::PrimaryKey, 0)]
#[case::append_only_past_the_inline_limit(Rows::AppendOnly, 10)]
#[case::primary_key_past_the_inline_limit(Rows::PrimaryKey, 10)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unpartitioned_clustered_table_is_rewritten_whole_by_merging_its_files(
    #[case] keyed_rows: Rows,
    #[case] inline_max_rows: usize,
) {
    const WRITE: i64 = 1_000;
    let (name, primary_key) = match keyed_rows {
        Rows::AppendOnly => ("unpartitioned_append_only", vec![]),
        Rows::PrimaryKey => ("unpartitioned_keyed", vec!["id".to_string()]),
    };
    let (provider, _dir) = create_cayenne_table_with_config(
        name,
        schema(),
        VortexConfig {
            cluster_by: vec!["v".to_string()],
            deletion_mode: DeletionMode::Key,
            inline_max_rows,
            compaction_background_interval_ms: 3_600_000,
            compaction_trigger_files: 1_000,
            compaction_trigger_protected_snapshots: 1_000,
            ..VortexConfig::default()
        },
        primary_key,
        SessionContext::new().runtime_env(),
    )
    .await;
    let mut expected = Vec::new();
    for round in 0..2_i64 {
        for write in 0..3 {
            let first = (round * 10 + write) * WRITE;
            let ids: Vec<i64> = (first..first + WRITE).collect();
            insert_batch(&provider, rows(&ids)).await;
            expected.extend(ids);
            if write == 1 {
                let deleted = [first, first - 1];
                delete_ids(&provider, &deleted).await;
                expected.retain(|id| !deleted.contains(id));
            }
        }
        assert_eq!(
            !protected_runs(&provider).is_empty(),
            matches!(keyed_rows, Rows::PrimaryKey),
            "premise: rows written after a delete go to a protected snapshot under a primary key"
        );
        let plan = whole_rewrite_plan(&provider).await;
        assert!(
            plan.contains("SortPreservingMergeExec") && !plan.contains("SortExec"),
            "round {round} merges sorted files:\n{plan}"
        );
        assert!(
            provider
                .rewrite_current_snapshot_for_compaction()
                .await
                .expect("the rewrite runs"),
            "round {round} commits"
        );
        let files = provider
            .list_snapshot_files_with_sizes(&provider.get_current_snapshot_id())
            .await
            .expect("list the files");
        assert_eq!((files.len(), protected_runs(&provider).len()), (1, 0));

        let ctx = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(1),
        );
        let scan = provider
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect("plan a scan");
        let batches = datafusion::physical_plan::collect(scan, ctx.task_ctx())
            .await
            .expect("scan the file");
        let column = |name: &str| -> Vec<i64> {
            batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column_by_name(name)
                        .expect("the column")
                        .as_primitive::<arrow::datatypes::Int64Type>()
                        .values()
                        .to_vec()
                })
                .collect()
        };
        let mut in_v_order = expected.clone();
        in_v_order.sort_by_key(|id| scramble(*id));
        assert_eq!(
            column("id"),
            in_v_order,
            "round {round}: every row, in v order"
        );
        assert_eq!(
            column("v"),
            in_v_order
                .iter()
                .map(|id| scramble(*id))
                .collect::<Vec<_>>(),
            "round {round}: every value with its id"
        );
    }
}

/// A small-file pass over an unpartitioned table clustered on one column
/// rewrites the whole table, so it keeps one sequence of files, where a sorted
/// table's merges some of its files.
#[rstest::rstest]
#[case::clustered("v", "", LastSmallFileCompactPath::Full)]
#[case::sorted("", "v", LastSmallFileCompactPath::Subset)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unpartitioned_clustered_tables_small_file_pass_rewrites_it_whole(
    #[case] cluster_by: &str,
    #[case] sort_column: &str,
    #[case] path: LastSmallFileCompactPath,
) {
    let columns = |column: &str| -> Vec<String> {
        (!column.is_empty())
            .then(|| column.to_string())
            .into_iter()
            .collect()
    };
    let (provider, _dir) = create_cayenne_table_with_config(
        "small_file_pass",
        schema(),
        VortexConfig {
            cluster_by: columns(cluster_by),
            sort_columns: columns(sort_column),
            inline_max_rows: 0,
            inline_max_bytes: 0,
            inline_max_buffer_bytes: 0,
            compaction_background_interval_ms: 3_600_000,
            compaction_trigger_files: 2,
            compaction_max_files_per_pick: 2,
            ..VortexConfig::default()
        },
        vec![],
        SessionContext::new().runtime_env(),
    )
    .await;
    let held = provider.hold_compaction().await;
    for write in 0..4 {
        let ids: Vec<i64> = (write * 1_000..(write + 1) * 1_000).collect();
        insert_batch(&provider, rows(&ids)).await;
    }
    drop(held);
    provider
        .compact_current_snapshot_small_files()
        .await
        .expect("the pass runs");
    provider
        .drain_in_flight_maintenance()
        .await
        .expect("drain the maintenance");
    let files = provider
        .list_snapshot_files_with_sizes(&provider.get_current_snapshot_id())
        .await
        .expect("list the files");
    assert_eq!(provider.last_small_file_compact_path(), path);
    if path == LastSmallFileCompactPath::Full {
        assert_eq!(files.len(), 1, "one sequence");
    }
    assert_eq!(
        scan_sorted_ids(&provider).await,
        (0..4_000).collect::<Vec<_>>()
    );
}

/// Stage a second file for the gaining keys, run a pass asked for three merge
/// groups, and return the groups it merged in and the files it wrote.
async fn merge_a_staged_second_file(table: &Table) -> (usize, Vec<String>) {
    table.provider.test_merge_groups.store(3, Ordering::Release);
    let before = table.files().await;
    table
        .write_and_settle(&more_of(GAINING, ROWS_PER_KEY), Writes::Staged)
        .await;
    let after = table.files().await;
    assert_eq!(
        (after.len(), table.provider.last_small_file_compact_path()),
        (before.len(), LastSmallFileCompactPath::Subset),
        "each key ends with one file"
    );
    (
        table
            .provider
            .test_last_merge_group_count
            .load(Ordering::Acquire),
        after
            .into_iter()
            .filter(|name| !before.contains(name))
            .collect(),
    )
}

/// The ids of a first write of every key and the gaining keys' second file,
/// without `deleted`.
fn ids_after_a_second_file(deleted: &[i64]) -> Vec<i64> {
    let mut ids: Vec<i64> = every_key()
        .into_iter()
        .chain(more_of(GAINING, ROWS_PER_KEY))
        .filter(|id| !deleted.contains(id))
        .collect();
    ids.sort_unstable();
    ids
}

/// A reopened table still merges the sorted files an earlier process wrote. One
/// reopened to cluster on another column sorts them by that column instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reopened_table_merges_only_files_in_its_current_cluster_column() {
    let gaining = usize::try_from(GAINING.end - GAINING.start).expect("gaining keys");
    for (name, column, merged_in) in [
        ("reopened_same_column", "v", 3),
        ("reopened_other_column", "pad", 1),
    ] {
        let table = keyed_table(name, Layout::ClusteredByV, Rows::AppendOnly).await;
        table.write_and_settle(&every_key(), Writes::Staged).await;
        let context = CayenneContext::new(
            &VortexConfig {
                cluster_by: vec![column.to_string()],
                ..table.provider.table_metadata.vortex_config.clone()
            },
            SessionContext::new().runtime_env(),
            name,
        );
        let provider = table.reopen_with(Some(context)).await;
        let table = Table { provider, ..table };
        let (groups, merged) = merge_a_staged_second_file(&table).await;
        assert_eq!((groups, merged.len()), (merged_in, gaining), "{name}");
        for file in &merged {
            let values: Vec<i64> = table
                .column_in_file_order(file, column)
                .await
                .iter()
                .flat_map(|chunk| {
                    chunk
                        .as_primitive::<arrow::datatypes::Int64Type>()
                        .values()
                        .to_vec()
                })
                .collect();
            assert!(values.is_sorted(), "{name}: {file} is in {column} order");
        }
        assert_eq!(
            scan_sorted_ids(&table.provider).await,
            ids_after_a_second_file(&[]),
            "{name}: every row once"
        );
    }
}

/// A pass over sorted files with position deletes drops the deleted rows, keeps
/// the rest in order, and retires the vectors, for a key that holds two files
/// and for one that holds a single file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pass_over_sorted_files_with_position_deletes_keeps_the_other_rows_in_order() {
    let table = keyed_table(
        "clustered_position_deletes",
        Layout::ClusteredByV,
        Rows::AppendOnly,
    )
    .await;
    table.write_and_settle(&every_key(), Writes::Staged).await;
    let deleted = [5, GAINING.start + KEYS];
    delete_ids(&table.provider, &deleted).await;
    let vectors = |provider: &CayenneTableProvider| {
        provider
            .pk_deletion_strategy()
            .position_cache()
            .load()
            .len()
    };
    assert_eq!(vectors(&table.provider), 2, "premise: one vector per file");

    let (_, merged) = merge_a_staged_second_file(&table).await;
    let gaining = usize::try_from(GAINING.end - GAINING.start).expect("gaining keys");
    assert_eq!(
        (merged.len(), vectors(&table.provider)),
        (gaining + 1, 0),
        "the gaining keys' files and key 5's were rewritten, and no vector is left"
    );
    for file in &merged {
        assert!(
            table.values_in_file_order(file).await.is_sorted(),
            "{file} is in v order"
        );
    }
    assert_eq!(
        scan_sorted_ids(&table.provider).await,
        ids_after_a_second_file(&deleted)
    );
}

/// The `Reading` of row `id`: NULL, NaN, both zeros and both infinities among
/// ordinary values.
fn reading(id: i64) -> Option<f64> {
    match scramble(id).rem_euclid(9) {
        0 => None,
        1 => Some(f64::NAN),
        2 => Some(-0.0),
        3 => Some(0.0),
        4 => Some(f64::NEG_INFINITY),
        5 => Some(f64::INFINITY),
        _ => Some(f64::from(
            i32::try_from(scramble(id)).expect("below a million"),
        )),
    }
}

/// Files clustered on a nullable float column with a mixed-case name merge into
/// files in its order, NaN after every number and NULL last, with every value
/// unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sorted_files_of_nulls_and_nans_merge_in_order() {
    use arrow::array::Float64Array;
    use arrow::datatypes::{Float64Type, Int64Type};

    let readings = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("Reading", DataType::Float64, true),
        Field::new("pad", DataType::Int64, false),
    ]));
    let batch = |ids: &[i64]| {
        let plain = rows(ids);
        RecordBatch::try_new(
            Arc::clone(&readings),
            vec![
                Arc::clone(plain.column(0)),
                Arc::new(ids.iter().map(|id| reading(*id)).collect::<Float64Array>()),
                Arc::clone(plain.column(2)),
            ],
        )
        .expect("a batch of readings")
    };
    let table = keyed_table_of(
        "clustered_nulls_and_nans",
        Layout::ClusteredByReading,
        Rows::AppendOnly,
        DeletionMode::Key,
        Arc::clone(&readings),
        KEYS,
    )
    .await;
    table.provider.test_merge_groups.store(3, Ordering::Release);
    table.stage_batch(batch(&every_key())).await;
    table.settle().await;
    let before = table.files().await;
    table
        .stage_batch(batch(&more_of(GAINING, ROWS_PER_KEY)))
        .await;
    table.settle().await;
    assert_eq!(
        (
            table.files().await.len(),
            table
                .provider
                .test_last_merge_group_count
                .load(Ordering::Acquire)
        ),
        (before.len(), 3),
        "the pass merged sorted runs"
    );
    for file in table
        .files()
        .await
        .iter()
        .filter(|name| !before.contains(name))
    {
        let values: Vec<Option<f64>> = table
            .column_in_file_order(file, "Reading")
            .await
            .iter()
            .flat_map(|chunk| {
                chunk
                    .as_primitive::<Float64Type>()
                    .iter()
                    .collect::<Vec<_>>()
            })
            .collect();
        let ordered = values.windows(2).all(|pair| match (pair[0], pair[1]) {
            (Some(a), Some(b)) => a.total_cmp(&b).is_le(),
            (_, None) => true,
            (None, Some(_)) => false,
        });
        assert!(ordered, "{file} is in Reading order: {values:?}");
    }

    let ctx = SessionContext::new();
    let batches = ctx
        .read_table(Arc::new(table.provider.clone_for_write()))
        .expect("read the table")
        .sort(vec![col("id").sort(true, false)])
        .expect("sort by id")
        .collect()
        .await
        .expect("collect");
    let seen: Vec<(i64, Option<u64>)> = batches
        .iter()
        .flat_map(|batch| {
            let ids = batch
                .column(0)
                .as_primitive::<Int64Type>()
                .values()
                .to_vec();
            let readings = batch.column(1).as_primitive::<Float64Type>();
            ids.into_iter()
                .zip(readings.iter().map(|value| value.map(f64::to_bits)))
                .collect::<Vec<_>>()
        })
        .collect();
    let expected: Vec<(i64, Option<u64>)> = ids_after_a_second_file(&[])
        .into_iter()
        .map(|id| (id, reading(id).map(f64::to_bits)))
        .collect();
    assert!(seen == expected, "every row once, its reading unchanged");
}

/// A replace sorts its rows after converting them to the table's types: the text
/// `"10"` sorts before `"9"`, and a file in that order would fail its check.
#[tokio::test]
async fn a_replace_converts_values_before_sorting_by_the_cluster_column() {
    use arrow::array::StringArray;
    use datafusion::datasource::memory::MemorySourceConfig;

    let ctx = SessionContext::new();
    let table = keyed_table_of(
        "replace_converts_first",
        Layout::ClusteredByV,
        Rows::AppendOnly,
        DeletionMode::Key,
        schema(),
        1,
    )
    .await;
    let text = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Utf8, false),
        Field::new("pad", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&text),
        vec![
            Arc::new(Int64Array::from(vec![0, 1, 2, 3])),
            Arc::new(StringArray::from(vec!["10", "9", "100", "1"])),
            Arc::new(Int64Array::from(vec![0; 4])),
        ],
    )
    .expect("a batch of text");
    let direct: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
        Arc::clone(&text),
        futures::stream::iter(vec![Ok(batch.clone())]),
    ));
    let input = MemorySourceConfig::try_new_exec(&[vec![batch]], text, None).expect("source");
    let write = table
        .provider
        .insert_into(&ctx.state(), input, InsertOp::Overwrite)
        .await
        .expect("plan the replace");
    datafusion::physical_plan::collect(write, ctx.task_ctx())
        .await
        .expect("the replace commits");
    let files = table.files().await;
    assert_eq!(files.len(), 1, "one key, one file: {files:?}");
    assert_eq!(table.values_in_file_order(&files[0]).await, [1, 9, 10, 100]);

    let prepared = table.provider.begin_overwrite(direct, 1).await;
    assert!(
        prepared.is_ok(),
        "a replace that skips the insert plan: {:?}",
        prepared.err()
    );
}

/// A load of unmeasured size keeps its arrival order, so one that arrives a key
/// at a time writes one file per key; sorted by the cluster column it would
/// interleave the keys and leave many small files each.
#[tokio::test]
async fn an_unmeasured_load_in_partition_order_writes_one_file_per_key() {
    let table = keyed_table_of(
        "load_one_file_per_key",
        Layout::ClusteredByV,
        Rows::AppendOnly,
        DeletionMode::Key,
        schema(),
        KEYS,
    )
    .await;
    table
        .provider
        .test_max_buffered_partition_bytes
        .store(256 * 1024, Ordering::Relaxed);
    let per_key = 5_000;
    let ids: Vec<i64> = (0..KEYS)
        .flat_map(|key| (0..per_key).map(move |i| i * KEYS + key))
        .collect();
    insert_batch(&table.provider, rows(&ids)).await;
    let files = table.files().await;
    assert_eq!(
        files.len(),
        usize::try_from(KEYS).expect("fits"),
        "{files:?}"
    );
}

/// Short of memory for all of a measured write, a sorted table's write sorts in
/// a smaller reservation and spills, while a table clustered on one column
/// writes it unsorted.
#[tokio::test]
async fn a_clustered_write_too_large_for_free_memory_is_not_sorted() {
    const MIB: usize = 1024 * 1024;
    let clustered = VortexConfig {
        cluster_by: vec!["v".to_string()],
        ..VortexConfig::default()
    };
    let sorted = VortexConfig {
        sort_columns: vec!["v".to_string()],
        ..VortexConfig::default()
    };
    for (name, config, sorts_when_short) in [
        ("short_sorted", sorted, true),
        ("short_clustered", clustered, false),
    ] {
        let env = datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
            .with_memory_limit(60 * MIB, 1.0)
            .build_arc()
            .expect("a runtime with 60 MiB");
        let (provider, _dir) =
            create_cayenne_table_with_config(name, schema(), config, vec![], env).await;
        let reserves = |mib: usize| {
            provider
                .reserve_write_sort(Some((mib * MIB) as u64))
                .expect("reserve")
                .is_some()
        };
        assert_eq!(
            (reserves(1), reserves(20)),
            (true, sorts_when_short),
            "{name}: whether a 1 MiB and a 20 MiB write sort with 60 MiB free"
        );
    }
}

/// A staged batch is measured before its rows are converted to the table's
/// types. One whose rows then outgrow the memory reserved for it is still
/// written whole and in order, and the write gives back what it took.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_batch_that_grows_when_converted_keeps_every_row_in_order() {
    use arrow::array::{DictionaryArray, Int32Array, StringArray};
    const ROWS: usize = 16_384;
    const FREE: usize = 60 * 1024 * 1024;
    let env = datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
        .with_memory_limit(FREE, 1.0)
        .build_arc()
        .expect("a runtime with 60 MiB");
    let of = |note: DataType| {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
            Field::new("note", note, false),
        ]))
    };
    let table = keyed_table_in(
        Arc::clone(&env),
        "grows_when_converted",
        Layout::ClusteredByV,
        Rows::AppendOnly,
        DeletionMode::Key,
        of(DataType::Utf8),
        1,
    )
    .await;
    let note = "n".repeat(2_048);
    let ids: Vec<i64> = (0..).take(ROWS).collect();
    let batch = RecordBatch::try_new(
        of(DataType::Dictionary(
            Box::new(DataType::Int32),
            Box::new(DataType::Utf8),
        )),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int64Array::from(
                ids.iter().map(|id| scramble(*id)).collect::<Vec<_>>(),
            )),
            Arc::new(DictionaryArray::new(
                Int32Array::from(vec![0; ROWS]),
                Arc::new(StringArray::from(vec![note.as_str()])),
            )),
        ],
    )
    .expect("a batch");
    let reserved = util::stream_utils::write_sort_bytes_for(
        &SessionContext::new().task_ctx(),
        Some(batch.get_array_memory_size() as u64),
    );
    assert!(
        reserved < FREE && reserved < 2 * ROWS * note.len(),
        "premise: the {reserved} bytes reserved fit, and hold less than the converted batch's sort needs"
    );
    let files = table.stage_batch(batch).await;
    assert_eq!(
        env.memory_pool.reserved(),
        0,
        "the write returns its memory"
    );
    let mut stored = Vec::new();
    for file in &files {
        let values = table.values_in_file_order(file).await;
        assert!(values.is_sorted(), "{file} is in v order");
        stored.extend(values);
    }
    let mut expected: Vec<i64> = ids.iter().map(|id| scramble(*id)).collect();
    stored.sort_unstable();
    expected.sort_unstable();
    assert!(stored == expected, "every value once");
    assert_eq!(scan_sorted_ids(&table.provider).await, ids);
}

/// Stage and commit three batches of a table's rows. Whether every staged file
/// holds its rows in `v` order, whether a query in `v` order sorts, and the ids
/// that query returns.
async fn staged_in_v_order(name: &str, layout: Layout) -> (bool, bool, Vec<i64>) {
    let table = keyed_table_of(
        name,
        layout,
        Rows::AppendOnly,
        DeletionMode::Key,
        schema(),
        2,
    )
    .await;
    let mut files_in_order = true;
    for write in 0..3_i64 {
        let ids: Vec<i64> = (write * 100..(write + 1) * 100).collect();
        let files = table.stage(&ids).await;
        assert_eq!(files.len(), 2, "one file per key");
        for file in &files {
            files_in_order &= table.values_in_file_order(file).await.is_sorted();
        }
    }
    let ctx = SessionContext::new();
    let plan = ctx
        .read_table(Arc::new(table.provider))
        .expect("read the table")
        .sort(vec![col("v").sort(true, false)])
        .expect("sort by v")
        .create_physical_plan()
        .await
        .expect("plan");
    let shown = datafusion::physical_plan::displayable(plan.as_ref())
        .indent(false)
        .to_string();
    let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("collect");
    let ids = batches
        .iter()
        .flat_map(|batch| {
            let ids = batch.column_by_name("id").expect("id");
            ids.as_primitive::<arrow::datatypes::Int64Type>()
                .values()
                .to_vec()
        })
        .collect();
    (files_in_order, shown.contains("SortExec"), ids)
}

/// A staged batch's files on a table clustered on one column are in that
/// column's order, as a sorted table's are, so compaction can merge them. A
/// query takes no order from them, so it reads them as before and sorts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn staged_files_clustered_on_one_column_are_in_its_order() {
    let mut expected: Vec<i64> = (0..300).collect();
    expected.sort_by_key(|id| scramble(*id));
    for (name, layout, files_in_order, sorts) in [
        ("runs_sorted", Layout::SortedByV, true, false),
        ("runs_clustered", Layout::ClusteredByV, true, true),
        ("runs_curve", Layout::ClusteredByVAndId, false, true),
    ] {
        assert_eq!(
            staged_in_v_order(name, layout).await,
            (files_in_order, sorts, expected.clone()),
            "{name}: whether its files are in v order, whether a query sorts, and its ids"
        );
    }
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

/// The plan a rewrite of the protected runs `runs` runs now, and its rows.
async fn protected_rewrite(
    provider: &CayenneTableProvider,
    runs: &[&String],
) -> (String, Vec<RecordBatch>) {
    let ctx = provider.create_compaction_session_context();
    let state = ctx.state();
    let thresholds = provider.protected_snapshots.load_full();
    let mut captures = Vec::new();
    for run in runs {
        captures.push(
            provider
                .capture_snapshot_files_under_fence(run)
                .await
                .expect("capture the run's files"),
        );
    }
    let inputs: Vec<RewriteInput<'_>> = runs
        .iter()
        .zip(&captures)
        .map(|(run, files)| RewriteInput {
            snapshot_id: run,
            threshold: thresholds[*run],
            files,
        })
        .collect();
    let order = provider.protected_rewrite_order().expect("order");
    let read = provider
        .plan_rewrite_read(
            &state,
            &inputs,
            RewriteScan::Snapshot,
            &provider.pk_column_indices.clone(),
            &provider.pk_deletion_snapshot(),
            usize::try_from(KEYS).expect("key count"),
            &order,
        )
        .await
        .expect("plan the read");
    let groups = match read {
        RewriteRead::Union(inputs) => vec![inputs],
        RewriteRead::KeyGroups(groups) => groups,
    };
    let mut shown = String::new();
    let mut batches = Vec::new();
    for inputs in groups {
        let plan = provider
            .order_merge_inputs(inputs, &order, &ctx.task_ctx())
            .expect("order the read");
        shown += &datafusion::physical_plan::displayable(plan.as_ref())
            .indent(false)
            .to_string();
        batches.extend(
            datafusion::physical_plan::collect(plan, ctx.task_ctx())
                .await
                .expect("read the runs"),
        );
    }
    (shown, batches)
}

/// The files a protected rewrite of a clustered table writes record their
/// order, one column's or a curve's, so the next one merges them, and drops the
/// rows deleted since.
#[rstest::rstest]
#[case::one_column("protected_runs", Layout::ClusteredByV)]
#[case::curve("protected_curve", Layout::ClusteredByVAndId)]
#[tokio::test]
async fn a_protected_rewrite_merges_the_files_the_last_one_wrote(
    #[case] name: &str,
    #[case] layout: Layout,
) {
    let (table, mut expected) = table_of_interleaved_runs_of(name, layout, 1).await;
    assert!(
        table
            .provider
            .compact_protected_snapshots_subset(usize::MAX)
            .await
            .expect("the merge runs")
    );
    let runs = protected_runs(&table.provider);
    assert_eq!(runs.len(), 1, "premise: one merged run");
    let deleted = [expected[0], expected[expected.len() / 2]];
    delete_ids(&table.provider, &deleted).await;
    expected.retain(|id| !deleted.contains(id));

    // The run stands in for two of its size.
    let (plan, batches) = protected_rewrite(&table.provider, &[&runs[0], &runs[0]]).await;
    assert!(!plan.contains("SortExec"), "{plan}");
    assert!(!plan.contains("sorts_rest=true"), "{plan}");
    let column = |name: &str| -> Vec<i64> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name(name)
                    .expect("the column")
                    .as_primitive::<arrow::datatypes::Int64Type>()
                    .values()
                    .to_vec()
            })
            .collect()
    };
    match table.provider.protected_rewrite_order().expect("order") {
        RewriteOrder::Curve(_) => {
            assert!(
                curve_keys_of(&table.provider, &batches).is_sorted(),
                "in curve order"
            );
        }
        _ => assert!(column("v").is_sorted(), "in v order"),
    }
    let mut ids = column("id");
    ids.sort_unstable();
    let twice: Vec<i64> = expected.iter().flat_map(|id| [*id, *id]).collect();
    assert_eq!(ids, twice, "each run's rows without the deleted ones");
}

/// A clustering column widened while a rewrite runs encodes its values as other
/// keys, so the write is refused and adds no data file. It records the order when
/// the column is as it was.
#[tokio::test]
async fn a_rewrite_whose_clustering_column_was_widened_meanwhile_is_refused() {
    let table = keyed_table_of(
        "curve_widened_meanwhile",
        Layout::ClusteredByVAndId,
        Rows::PrimaryKey,
        DeletionMode::Key,
        schema(),
        1,
    )
    .await;
    let provider = &table.provider;
    let written = rows(&(0..500).collect::<Vec<_>>());
    let bounds = |name: &str| {
        let values = written[name].as_primitive::<arrow::datatypes::Int64Type>();
        let key = |value: Option<i64>| {
            crate::provider::clustering::bound_key(&ScalarValue::Int64(value), &DataType::Int64)
                .expect("a key")
        };
        Some((
            key(arrow::compute::min(values)),
            key(arrow::compute::max(values)),
        ))
    };
    let bounds = [bounds("v"), bounds("id")];
    let index = |name: &str| schema().index_of(name).expect("a column");
    let function = |schema: &Schema| {
        Arc::new(
            crate::provider::clustering::ClusterFunction::try_new(
                schema,
                vec![index("v"), index("id")],
                &bounds,
            )
            .expect("a function"),
        )
    };
    let narrow = Schema::new(
        schema()
            .fields()
            .iter()
            .map(|field| match field.name().as_str() {
                "v" => Arc::new(Field::new("v", DataType::Int32, field.is_nullable())),
                _ => Arc::clone(field),
            })
            .collect::<Vec<_>>(),
    );
    let current = function(&schema());
    let columns = [
        Arc::clone(written.column(index("v"))),
        Arc::clone(written.column(index("id"))),
    ];
    let keys = current.scale().keys(&columns).expect("keys");
    let mut order: Vec<u32> = (0..500).collect();
    order.sort_by_key(|row| keys.value(*row as usize).to_vec());
    let clustered =
        arrow::compute::take_record_batch(&written, &arrow::array::UInt32Array::from(order))
            .expect("the rows in curve order");

    let ctx = provider.create_compaction_session_context();
    let state = ctx.state();
    let write = async |function: &Arc<crate::provider::clustering::ClusterFunction>| {
        let snapshot_id = uuid::Uuid::now_v7().to_string();
        let written = provider
            .write_to_snapshot_with_schema(
                single_batch_stream(clustered.clone()),
                provider.target_file_size_bytes(),
                &snapshot_id,
                1,
                None,
                crate::provider::delta_encoding::WritePolicy::MAINTENANCE_SERIAL,
                None,
                None,
                provider.table_schema(),
                Some(Arc::clone(function)),
            )
            .await
            .map(|(rows, _, _)| rows);
        let url = CayenneTableProvider::snapshot_listing_url(
            provider.data_root(),
            &provider.table_metadata.table_id,
            &snapshot_id,
        )
        .expect("the snapshot's location");
        let store = ctx
            .runtime_env()
            .object_store(&url)
            .expect("the table's store");
        // The table's snapshots share the directory.
        let mut files: Vec<object_store::ObjectMeta> =
            futures::TryStreamExt::try_collect(store.list(Some(url.prefix())))
                .await
                .expect("list the snapshot");
        files.retain(|file| file.location.extension() == Some("vortex"));
        let recording = provider
            .snapshot_format
            .files_recording(&state, &store, files, function.as_ref())
            .await
            .expect("read the footers");
        (written, recording)
    };
    let (written, recording) = write(&current).await;
    assert_eq!(written.expect("the write"), 500, "every row once");
    assert_eq!(recording, [true]);

    let (written, recording) = write(&function(&narrow)).await;
    let error = written.expect_err("the write is refused").to_string();
    assert!(
        error.contains("a clustering column changed its type meanwhile"),
        "{error}"
    );
    assert_eq!(recording, [false], "only the first write's file");
}

/// The curve key of every row of `batches`, by the function a rewrite of
/// `provider`'s table uses now.
fn curve_keys_of(provider: &CayenneTableProvider, batches: &[RecordBatch]) -> Vec<Vec<u8>> {
    let RewriteOrder::Curve(function) = provider.protected_rewrite_order().expect("order") else {
        panic!("the table is clustered along a curve");
    };
    batches
        .iter()
        .flat_map(|batch| {
            let columns: Vec<_> = function
                .indices()
                .iter()
                .map(|&index| Arc::clone(batch.column(index)))
                .collect();
            let keys = function.scale().keys(&columns).expect("keys");
            keys.iter()
                .map(|key| key.expect("a key").to_vec())
                .collect::<Vec<_>>()
        })
        .collect()
}

fn sorted_ids(batches: &[RecordBatch]) -> Vec<i64> {
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch["id"]
                .as_primitive::<arrow::datatypes::Int64Type>()
                .values()
                .to_vec()
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// A merge whose every row is deleted leaves a run without files, and a later
/// rewrite of such runs alone reads no rows rather than failing.
#[tokio::test]
async fn a_protected_rewrite_of_runs_without_files_reads_no_rows() {
    let (table, ids) =
        table_of_interleaved_runs_of("curve_no_rows", Layout::ClusteredByVAndId, 1).await;
    delete_ids(&table.provider, &ids).await;
    assert!(
        table
            .provider
            .compact_protected_snapshots_subset(usize::MAX)
            .await
            .expect("the merge runs")
    );
    let runs = protected_runs(&table.provider);
    assert_eq!(runs.len(), 1, "premise: one merged run");
    assert!(
        table
            .provider
            .list_snapshot_files_with_sizes(&runs[0])
            .await
            .expect("list the run")
            .is_empty(),
        "premise: it holds no file"
    );
    let (_, batches) = protected_rewrite(&table.provider, &[&runs[0], &runs[0]]).await;
    assert_eq!(sorted_ids(&batches), Vec::<i64>::new());
}

/// Files that record the table's clustering function are merged with a sort of
/// the files that do not, and every row still lands in curve order, once.
#[tokio::test]
async fn a_protected_rewrite_along_a_curve_sorts_only_the_files_not_clustered_yet() {
    let (table, mut expected) =
        table_of_interleaved_runs_of("curve_and_unsorted", Layout::ClusteredByVAndId, 1).await;
    let unclustered = protected_runs(&table.provider);
    let runs: Vec<&String> = unclustered.iter().collect();
    let (plan, batches) = protected_rewrite(&table.provider, &runs).await;
    assert!(
        !plan.contains("MergeRunsExec"),
        "none clustered yet: {plan}"
    );
    assert!(plan.contains("SortExec"), "{plan}");
    assert!(curve_keys_of(&table.provider, &batches).is_sorted());
    assert_eq!(sorted_ids(&batches), expected);

    assert!(
        table
            .provider
            .compact_protected_snapshots_subset(usize::MAX)
            .await
            .expect("the merge runs")
    );
    let merged = protected_runs(&table.provider);
    assert_eq!(merged.len(), 1, "premise: one merged run");
    let clustered = table
        .provider
        .list_snapshot_files_with_sizes(&merged[0])
        .await
        .expect("list the merged run")
        .len();

    // Between the first two runs' ids, so that no column's range grows.
    let late: Vec<i64> = (0..400).map(|i| 30_000_000 + i).collect();
    let sequence = table
        .provider
        .reserve_sequences_local(1)
        .await
        .expect("a sequence for the late rows");
    table
        .provider
        .seed_protected_snapshot_at_sequence(single_batch_stream(rows(&late)), sequence, 1, None)
        .await
        .expect("seed the late rows");
    expected.extend(&late);
    expected.sort_unstable();
    let both = protected_runs(&table.provider);
    assert_eq!(both.len(), 2, "premise: the late rows are a run");
    let runs: Vec<&String> = both.iter().collect();
    let (plan, batches) = protected_rewrite(&table.provider, &runs).await;
    let expected_merge = format!("runs={clustered}, sorts_rest=true");
    assert!(plan.contains(&expected_merge), "{expected_merge}: {plan}");
    assert!(curve_keys_of(&table.provider, &batches).is_sorted());
    assert_eq!(sorted_ids(&batches), expected);
}

/// A protected rewrite merges only when every file it reads is a sorted run. One
/// large write among them records no order, and a merge of the others beside a
/// sort of it would need memory that the sort takes and the merge cannot spill,
/// so then every row is sorted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_protected_rewrite_with_one_unsorted_run_sorts_every_row() {
    let (table, ids) =
        table_of_interleaved_runs_of("protected_mixed", Layout::ClusteredByV, 1).await;
    let sorted = protected_runs(&table.provider);
    assert!(sorted.len() >= 2, "premise: sorted runs: {sorted:?}");
    // Past the size a write measures.
    let first = ids.iter().max().expect("a row") + 1;
    let large = (0..40).map(move |part| {
        let start = first + part * 8_192;
        Ok(rows(&(start..start + 8_192).collect::<Vec<_>>()))
    });
    let sequence = table
        .provider
        .reserve_sequences_local(1)
        .await
        .expect("a sequence for the load");
    let load = Box::pin(RecordBatchStreamAdapter::new(
        schema(),
        futures::stream::iter(large),
    ));
    table
        .provider
        .seed_protected_snapshot_at_sequence(load, sequence, 1, None)
        .await
        .expect("seed the load");
    let all = protected_runs(&table.provider);
    assert_eq!(all.len(), sorted.len() + 1, "premise: the load is a run");

    let mut all_ids = ids.clone();
    all_ids.extend(first..first + 40 * 8_192);
    for (runs, expected) in [(&sorted, &ids), (&all, &all_ids)] {
        let merges = runs.len() == sorted.len();
        let runs: Vec<&String> = runs.iter().collect();
        let (plan, batches) = protected_rewrite(&table.provider, &runs).await;
        // Below the merge is either a sort of every row or no sort at all.
        let below_merge = plan.lines().find(|line| !line.contains("Merge"));
        assert_eq!(
            below_merge.is_some_and(|line| line.trim_start().starts_with("SortExec")),
            !merges,
            "{plan}"
        );
        assert_eq!(plan.contains("SortExec"), !merges, "{plan}");
        let values = |name: &str| -> Vec<i64> {
            batches
                .iter()
                .flat_map(|batch| {
                    batch[name]
                        .as_primitive::<arrow::datatypes::Int64Type>()
                        .values()
                        .to_vec()
                })
                .collect()
        };
        assert!(values("v").is_sorted(), "in v order");
        let mut read = values("id");
        read.sort_unstable();
        assert!(read == *expected, "every row once");
    }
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

/// Rows `ids` as their `round`th version, whose other values differ from every
/// other round's.
fn version_of(ids: &[i64], round: i64) -> RecordBatch {
    let versions = rows(
        &ids.iter()
            .map(|id| id + round * 1_000_003)
            .collect::<Vec<_>>(),
    );
    let mut columns = versions.columns().to_vec();
    columns[0] = Arc::new(Int64Array::from(ids.to_vec()));
    RecordBatch::try_new(versions.schema(), columns).expect("a batch")
}

/// The `id` and `v` of each row of `batches`, by `id`.
fn ids_and_values(batches: &[RecordBatch]) -> Vec<(i64, i64)> {
    let mut rows = Vec::new();
    for batch in batches {
        let values = |name: &str| {
            batch
                .column_by_name(name)
                .expect("the column")
                .as_primitive::<arrow::datatypes::Int64Type>()
                .values()
                .to_vec()
        };
        rows.extend(values("id").into_iter().zip(values("v")));
    }
    rows.sort_unstable();
    rows
}

/// The version of each row that `provider` serves, by its `v`.
async fn served_values(provider: &CayenneTableProvider) -> Vec<(i64, i64)> {
    let ctx = SessionContext::new();
    let scan = provider
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("plan a scan");
    let batches = datafusion::physical_plan::collect(scan, ctx.task_ctx())
        .await
        .expect("collect");
    ids_and_values(&batches)
}

/// A write that holds a key twice keeps its last row, and its files are still
/// sorted runs.
#[rstest::rstest]
#[case::files_of_four_keys(4)]
#[case::files_of_one_key(1)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_small_write_that_repeats_keys_leaves_sorted_files(#[case] keys: i64) {
    let mut table = keyed_table_of(
        &format!("repeats_keys_{keys}"),
        Layout::ClusteredByV,
        Rows::PrimaryKey,
        DeletionMode::Key,
        schema(),
        keys,
    )
    .await;
    table.provider.table_metadata.on_conflict = Some(OnConflict::Upsert(
        datafusion_table_providers::util::column_reference::ColumnReference::new(vec![
            "id".to_string(),
        ]),
    ));
    let provider = &table.provider;
    let ids: Vec<i64> = (0..2_000).collect();
    let repeated: Vec<i64> = (500..1_500).collect();
    insert_batch(provider, version_of(&ids, 0)).await;
    let load = protected_runs(provider);

    let ctx = SessionContext::new();
    let input = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
        &[vec![version_of(&ids, 1), version_of(&repeated, 2)]],
        schema(),
        None,
    )
    .expect("a source of two batches");
    let plan = provider
        .insert_into(
            &ctx.state(),
            input,
            datafusion::logical_expr::dml::InsertOp::Append,
        )
        .await
        .expect("plan the write");
    datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("write");

    let expected: Vec<(i64, i64)> = ids
        .iter()
        .map(|id| {
            let round = if repeated.contains(id) { 2 } else { 1 };
            (*id, scramble(id + round * 1_000_003))
        })
        .collect();
    let runs = protected_runs(provider);
    let written: Vec<&String> = runs.iter().filter(|run| !load.contains(run)).collect();
    assert_eq!(written.len(), 1, "premise: the write is one snapshot");
    let (plan, batches) = protected_rewrite(provider, &written).await;
    assert_eq!(ids_and_values(&batches), expected, "what the write holds");
    assert!(!plan.contains("SortExec:"), "its files are sorted:\n{plan}");
    assert_eq!(
        served_values(provider).await,
        expected,
        "what a query reads"
    );
}

/// Rows replaced again and again, so that each version is in another protected
/// snapshot with its own deletion threshold: every rewrite that merges the
/// snapshots as sorted runs keeps each row's latest version alone, in order.
#[rstest::rstest]
#[case::merge_by_key_group(Some(ProtectedPass::Merge), KEYS)]
#[case::merge_in_one_read(Some(ProtectedPass::Merge), 1)]
#[case::bake_by_key_group(Some(ProtectedPass::Bake), KEYS)]
#[case::bake_in_one_read(Some(ProtectedPass::Bake), 1)]
#[case::unpartitioned_whole(None, 1)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rewrite_of_sorted_runs_keeps_the_latest_version_of_a_replaced_row(
    #[case] pass: Option<ProtectedPass>,
    #[case] keys: i64,
) {
    const IDS: i64 = 2_000;
    let name = format!("replaced_{pass:?}_{keys}")
        .to_lowercase()
        .replace(['(', ')'], "_");
    let (mut provider, _dir) = if pass.is_some() {
        let table = keyed_table_of(
            &name,
            Layout::ClusteredByV,
            Rows::PrimaryKey,
            DeletionMode::Key,
            schema(),
            keys,
        )
        .await;
        (table.provider, None)
    } else {
        let (provider, dir) = create_cayenne_table_with_config(
            &name,
            schema(),
            VortexConfig {
                cluster_by: vec!["v".to_string()],
                deletion_mode: DeletionMode::Key,
                inline_max_rows: 0,
                inline_max_bytes: 0,
                inline_max_buffer_bytes: 0,
                compaction_background_interval_ms: 3_600_000,
                compaction_trigger_files: 1_000,
                compaction_trigger_protected_snapshots: 1_000,
                ..VortexConfig::default()
            },
            vec!["id".to_string()],
            SessionContext::new().runtime_env(),
        )
        .await;
        (provider, Some(dir))
    };
    provider.table_metadata.on_conflict = Some(OnConflict::Upsert(
        datafusion_table_providers::util::column_reference::ColumnReference::new(vec![
            "id".to_string(),
        ]),
    ));
    let mut latest = std::collections::BTreeMap::new();
    // Fewer snapshots than start a merge on their own.
    for round in 0..6_i64 {
        // Each round replaces a different two thirds of the rows.
        let ids: Vec<i64> = (0..IDS).filter(|id| (id + round) % 3 != 0).collect();
        insert_batch(&provider, version_of(&ids, round)).await;
        for id in ids {
            latest.insert(id, scramble(id + round * 1_000_003));
        }
        if round == 0 && pass.is_none() {
            // The load into the empty table is unsorted.
            assert!(
                provider
                    .rewrite_current_snapshot_for_compaction()
                    .await
                    .expect("the first rewrite runs")
            );
        }
    }
    let mut expected: Vec<(i64, i64)> = latest.into_iter().collect();
    let before = protected_runs(&provider);
    assert_eq!(
        before.len(),
        if pass.is_some() { 6 } else { 5 },
        "premise: one protected snapshot a round, without the rewritten first round"
    );
    assert_eq!(
        served_values(&provider).await,
        expected,
        "before the rewrite"
    );
    let merges = |plan: &str| {
        assert!(
            plan.contains("SortPreservingMergeExec") && !plan.contains("SortExec"),
            "merges sorted files:\n{plan}"
        );
    };
    let committed = match pass {
        Some(ProtectedPass::Merge) => {
            // The load into the empty table is unsorted, and every row of it is
            // replaced in the snapshots after it.
            let thresholds = provider.protected_snapshots.load_full();
            let first = before
                .iter()
                .min_by_key(|run| thresholds[*run])
                .expect("a first snapshot");
            let later: Vec<&String> = before.iter().filter(|run| *run != first).collect();
            let (plan, batches) = protected_rewrite(&provider, &later).await;
            merges(&plan);
            assert_eq!(ids_and_values(&batches), expected, "what the merge writes");
            // Snapshots of other rows, as many as a merge needs to start.
            let needed = provider.context.compaction_trigger_protected_snapshots();
            for extra in before.len()..needed {
                let first_id = 1_000_000 * i64::try_from(extra).expect("snapshot index");
                let ids: Vec<i64> = (first_id..first_id + IDS).collect();
                let sequence = provider
                    .reserve_sequences_local(1)
                    .await
                    .expect("a sequence for the snapshot");
                provider
                    .seed_protected_snapshot_at_sequence(
                        single_batch_stream(rows(&ids)),
                        sequence,
                        1,
                        None,
                    )
                    .await
                    .expect("seed a snapshot");
                expected.extend(ids.iter().map(|id| (*id, scramble(*id))));
            }
            provider
                .compact_protected_snapshots_subset(usize::MAX)
                .await
                .expect("the merge runs")
        }
        Some(ProtectedPass::Bake) => {
            provider.test_bake_files.lock().rewrite_all = true;
            provider
                .bake_seq_prefix_protected_snapshots()
                .await
                .expect("the bake runs")
        }
        None => {
            merges(&whole_rewrite_plan(&provider).await);
            provider
                .rewrite_current_snapshot_for_compaction()
                .await
                .expect("the rewrite runs")
        }
    };
    assert!(committed, "premise: the rewrite commits");
    let after = protected_runs(&provider);
    let left = before.iter().filter(|run| after.contains(run)).count();
    // A bake takes the oldest snapshots only.
    assert!(
        left == 0 || (matches!(pass, Some(ProtectedPass::Bake)) && left < before.len()),
        "premise: the rewrite took in the snapshots of the replaced rows, all but {left}"
    );
    assert_eq!(
        served_values(&provider).await,
        expected,
        "after the rewrite"
    );
}

/// A file a table wrote unsorted makes its rewrite sort every row, and what the
/// rewrite writes is in order again, so the next one merges.
#[rstest::rstest]
#[case::append_only(Rows::AppendOnly)]
#[case::primary_key(Rows::PrimaryKey)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rewrite_of_sorted_and_unsorted_files_leaves_the_table_sorted(#[case] keyed_rows: Rows) {
    let (name, primary_key) = match keyed_rows {
        Rows::AppendOnly => ("mixed_append_only", vec![]),
        Rows::PrimaryKey => ("mixed_keyed", vec!["id".to_string()]),
    };
    let (provider, _dir) = create_cayenne_table_with_config(
        name,
        schema(),
        VortexConfig {
            cluster_by: vec!["v".to_string()],
            deletion_mode: DeletionMode::Key,
            inline_max_rows: 0,
            inline_max_bytes: 0,
            inline_max_buffer_bytes: 0,
            target_vortex_file_size_mb: 1,
            compaction_background_interval_ms: 3_600_000,
            compaction_trigger_files: 1_000,
            compaction_trigger_protected_snapshots: 1_000,
            ..VortexConfig::default()
        },
        primary_key,
        SessionContext::new().runtime_env(),
    )
    .await;
    insert_batch(&provider, rows(&(0..1_000).collect::<Vec<_>>())).await;
    // Past the size a write measures.
    let ctx = SessionContext::new();
    let large: Vec<RecordBatch> = (0..40)
        .map(|part| rows(&(1_000 + part * 8_192..1_000 + (part + 1) * 8_192).collect::<Vec<_>>()))
        .collect();
    let input =
        datafusion::datasource::memory::MemorySourceConfig::try_new_exec(&[large], schema(), None)
            .expect("source");
    let write = provider
        .insert_into(&ctx.state(), input, InsertOp::Append)
        .await
        .expect("plan the load");
    datafusion::physical_plan::collect(write, ctx.task_ctx())
        .await
        .expect("the load commits");
    let plan = whole_rewrite_plan(&provider).await;
    assert!(
        plan.contains("SortExec"),
        "premise: an unsorted file:\n{plan}"
    );
    let last = 1_000 + 40 * 8_192;
    let mut expected: Vec<i64> = (0..last).collect();
    assert!(
        provider
            .rewrite_current_snapshot_for_compaction()
            .await
            .expect("the rewrite runs")
    );
    assert!(
        scan_sorted_ids(&provider).await == expected,
        "every row once"
    );

    let more: Vec<i64> = (last..last + 1_000).collect();
    insert_batch(&provider, rows(&more)).await;
    expected.extend(more);
    let plan = whole_rewrite_plan(&provider).await;
    assert!(
        plan.contains("SortPreservingMergeExec") && !plan.contains("SortExec"),
        "every file is sorted:\n{plan}"
    );
    assert!(
        provider
            .rewrite_current_snapshot_for_compaction()
            .await
            .expect("the rewrite runs")
    );
    assert!(
        scan_sorted_ids(&provider).await == expected,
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
