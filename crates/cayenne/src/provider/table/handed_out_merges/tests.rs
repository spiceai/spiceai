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

//! A writer and a replica over one store: the replica merges the snapshots the
//! writer hands it, and both serve the rows a plain map of the same writes holds.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::Int64Array;
use arrow_schema::{DataType, Field, Schema};
use datafusion::prelude::SessionContext;
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};

use super::*;
use crate::catalog::MetadataCatalog;
use crate::metadata::{CreateTableOptions, ObjectStoreConfig, VortexConfig};
use crate::metastore::object_native::{
    Access, NativeCatalogConfig, ObjectNativeCatalog, new_dataset_folder,
};
use crate::provider::maintenance_metrics::recorded_compactions;
use crate::provider::table::CayenneTableProviderBuilder;

const LOCATION: &str = "s3://bucket/state/cayenne/v1";

struct Instance {
    ctx: SessionContext,
    table: Arc<CayenneTableProvider>,
}

struct Pair {
    name: &'static str,
    bucket: Arc<dyn ObjectStore>,
    data_url: String,
    writer: Instance,
    replica: Instance,
    /// What the writes so far leave, by key.
    expected: BTreeMap<i64, i64>,
}

async fn open_catalog(bucket: &Arc<dyn ObjectStore>, access: Access) -> Arc<ObjectNativeCatalog> {
    let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
        Arc::clone(bucket),
        Path::from("state/cayenne/v1/catalog"),
        LOCATION,
        NativeCatalogConfig {
            access,
            ..NativeCatalogConfig::default()
        },
    )
    .await
    .expect("open the object-native catalog");
    catalog.init().await.expect("init the catalog");
    Arc::new(catalog)
}

fn builder(
    bucket: &Arc<dyn ObjectStore>,
    data_url: &str,
    catalog: &Arc<ObjectNativeCatalog>,
    ctx: &SessionContext,
) -> CayenneTableProviderBuilder {
    CayenneTableProviderBuilder::new(
        Arc::clone(catalog) as Arc<dyn MetadataCatalog>,
        ctx.runtime_env(),
    )
    .with_object_store(ObjectStoreConfig {
        url: url::Url::parse(data_url).expect("data url"),
        store: Arc::clone(bucket),
    })
}

impl Instance {
    fn new(name: &str, ctx: SessionContext, table: CayenneTableProvider) -> Self {
        let table = Arc::new(table);
        ctx.register_table(name, Arc::clone(&table) as _)
            .expect("register the table");
        Self { ctx, table }
    }

    async fn run(&self, sql: &str) {
        self.ctx
            .sql(sql)
            .await
            .expect("plan")
            .collect()
            .await
            .expect("run");
    }

    async fn rows(&self, name: &str) -> Vec<(i64, i64)> {
        let batches = self
            .ctx
            .sql(&format!("SELECT id, v FROM {name} ORDER BY id, v"))
            .await
            .expect("plan the query")
            .collect()
            .await
            .expect("query");
        batches
            .iter()
            .flat_map(|batch| {
                let column = |index: usize| {
                    batch
                        .column(index)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("int64")
                        .values()
                        .to_vec()
                };
                column(0).into_iter().zip(column(1))
            })
            .collect()
    }
}

impl Pair {
    /// A keyed table whose writer leaves merges to the instance that asked, and
    /// a replica of it, after `batches` upserts and a delete.
    async fn with_batches(name: &'static str, batches: i64) -> Self {
        let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = open_catalog(&bucket, Access::Writer).await;
        let data_url = format!(
            "s3://bucket/{}/{}/data",
            catalog.datasets_prefix(),
            new_dataset_folder(name)
        );
        let ctx = SessionContext::new();
        let written = builder(&bucket, &data_url, &catalog, &ctx)
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema: Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("v", DataType::Int64, false),
                ])),
                primary_key: vec!["id".to_string()],
                on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                    "id".to_string(),
                ]))),
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    compaction_background_interval_ms: 600_000,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create the writer's table");
        let writer = Instance::new(name, ctx, written);
        assert!(
            writer
                .table
                .hand_out_merge()
                .await
                .expect("ask while empty")
                .is_none(),
            "an empty table has nothing to merge"
        );

        let ctx = SessionContext::new();
        let catalog = open_catalog(&bucket, Access::Replica).await;
        let followed = builder(&bucket, &data_url, &catalog, &ctx)
            .open(name)
            .await
            .expect("open the replica's table");
        followed.set_replica_view_lag(Duration::ZERO);
        let replica = Instance::new(name, ctx, followed);
        let mut pair = Self {
            name,
            bucket,
            data_url,
            writer,
            replica,
            expected: BTreeMap::new(),
        };
        for batch in 0..batches {
            pair.upsert(batch * 50, batch * 50 + 99, batch).await;
        }
        pair.delete(60, 69).await;
        pair
    }

    async fn upsert(&mut self, first: i64, last: i64, v: i64) {
        self.writer
            .run(&format!(
                "INSERT INTO {} SELECT value AS id, {v} AS v FROM generate_series({first}, {last})",
                self.name
            ))
            .await;
        self.expected.extend((first..=last).map(|id| (id, v)));
    }

    async fn delete(&mut self, first: i64, last: i64) {
        self.writer
            .run(&format!(
                "DELETE FROM {} WHERE id BETWEEN {first} AND {last}",
                self.name
            ))
            .await;
        self.expected.retain(|id, _| !(first..=last).contains(id));
    }

    async fn hand_out(&self) -> HandedOutMerge {
        let merge = self
            .writer
            .table
            .hand_out_merge()
            .await
            .expect("hand out")
            .expect("a merge is due");
        HandedOutMerge::from_bytes(self.name, &merge.to_bytes()).expect("decode the hand-out")
    }

    async fn merge(&self, merge: &HandedOutMerge) -> MergedSnapshot {
        let merged = self
            .replica
            .table
            .run_handed_out_merge(merge.clone())
            .await
            .expect("merge on the replica")
            .expect("the replica holds the inputs");
        MergedSnapshot::from_bytes(self.name, &merged.to_bytes()).expect("decode the merge")
    }

    async fn commit(&self, merged: &MergedSnapshot) -> MergeCommitOutcome {
        self.writer
            .table
            .commit_handed_out_merge(merged)
            .await
            .expect("a definite outcome")
    }

    /// Both instances, and one that opens the location now, serve the oracle.
    async fn assert_rows(&self) {
        let expected: Vec<(i64, i64)> = self.expected.iter().map(|(id, v)| (*id, *v)).collect();
        assert_eq!(self.writer.rows(self.name).await, expected, "the writer");
        assert_eq!(self.replica.rows(self.name).await, expected, "the replica");
        let ctx = SessionContext::new();
        let catalog = open_catalog(&self.bucket, Access::Replica).await;
        let opened = builder(&self.bucket, &self.data_url, &catalog, &ctx)
            .open(self.name)
            .await
            .expect("open the location again");
        let opened = Instance::new(self.name, ctx, opened);
        assert_eq!(opened.rows(self.name).await, expected, "a new instance");
    }

    fn live(&self) -> BTreeSet<String> {
        self.writer
            .table
            .protected_snapshots
            .load()
            .keys()
            .cloned()
            .collect()
    }

    fn replica_outcomes(&self) -> Vec<CompactionOutcome> {
        recorded_compactions::take(self.name)
            .into_iter()
            .filter(|(kind, _)| *kind == CompactionKind::ProtectedSubset)
            .map(|(_, outcome)| outcome)
            .filter(|outcome| !outcome.as_str().starts_with("declined_"))
            .collect()
    }
}

fn refused(outcome: &MergeCommitOutcome) -> &str {
    match outcome {
        MergeCommitOutcome::Refused { reason } => reason,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// Rows the replica merged stay as the writes left them, those that came while
/// it merged included, and a second return commits nothing again.
#[tokio::test(flavor = "multi_thread")]
async fn a_replicas_merge_commits_beside_the_writes_that_came_meanwhile() {
    let mut pair = Pair::with_batches("handed_out_commits", 9).await;
    let before = pair.live();
    let merge = pair.hand_out().await;
    let inputs: BTreeSet<String> = merge
        .inputs
        .iter()
        .map(|input| input.snapshot_id.clone())
        .collect();
    assert!(inputs.len() >= 2 && inputs.is_subset(&before), "{inputs:?}");
    let merged = pair.merge(&merge).await;
    assert!(
        merged.rows_read > merged.rows(),
        "the merge leaves out superseded rows, so it proves it applies deletes"
    );
    pair.upsert(20, 40, 100).await;
    pair.delete(80, 89).await;
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    let live = pair.live();
    assert!(live.contains(&merged.snapshot_id) && live.is_disjoint(&inputs));
    pair.assert_rows().await;
    assert_eq!(
        pair.commit(&merged).await,
        MergeCommitOutcome::AlreadyCommitted
    );
    pair.assert_rows().await;
    assert_eq!(pair.replica_outcomes(), [CompactionOutcome::Committed]);
}

/// While an instance asks, the writer leaves the merge, and it merges what an
/// instance took and did not return in time. A late return then changes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn the_writer_merges_what_was_not_returned_in_time() {
    let pair = Pair::with_batches("handed_out_expires", 9).await;
    assert!(pair.writer.table.leaves_merge_to_other_instances());
    let merge = pair.hand_out().await;
    let merged = pair.merge(&merge).await;
    for claimed in pair
        .writer
        .table
        .handed_out_merges
        .lock()
        .claimed
        .values_mut()
    {
        claimed.expires_at = Instant::now();
    }
    assert!(!pair.writer.table.leaves_merge_to_other_instances());
    assert!(
        pair.writer
            .table
            .hand_out_merge()
            .await
            .expect("ask again")
            .is_none(),
        "the writer keeps the merge for itself"
    );
    assert!(
        pair.writer
            .table
            .compact_protected_snapshots_subset(usize::MAX)
            .await
            .expect("the writer merges"),
        "the claim was released"
    );
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Overtaken);
    pair.assert_rows().await;
    assert_eq!(
        pair.replica_outcomes(),
        [
            CompactionOutcome::Expired,
            CompactionOutcome::Committed,
            CompactionOutcome::AbortedConcurrentChange,
        ]
    );
}

/// An overwrite replaces the rows a merge read: the merge must not bring them
/// back.
#[tokio::test(flavor = "multi_thread")]
async fn an_overwrite_drops_the_merge_it_overtook() {
    let mut pair = Pair::with_batches("handed_out_overwritten", 9).await;
    let merge = pair.hand_out().await;
    let merged = pair.merge(&merge).await;
    pair.writer
        .run(&format!(
            "INSERT OVERWRITE {} SELECT value AS id, 7 AS v FROM generate_series(1, 5)",
            pair.name
        ))
        .await;
    pair.expected = (1..=5).map(|id| (id, 7)).collect();
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Overtaken);
    pair.assert_rows().await;
}

/// A merge whose files or rows are not what it declares does not commit, and its
/// inputs go to the writer.
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_that_does_not_match_its_inputs_or_files_is_refused() {
    let pair = Pair::with_batches("handed_out_invalid", 9).await;
    let before = pair.live();
    let merge = pair.hand_out().await;
    let merged = pair.merge(&merge).await;

    let lost_rows = MergedSnapshot {
        rows_read: merged.rows_read - 1,
        ..merged.clone()
    };
    let outcome = pair.commit(&lost_rows).await;
    assert_eq!(
        refused(&outcome),
        format!(
            "it read {} rows, and its snapshots hold {}",
            merged.rows_read - 1,
            merged.rows_read
        )
    );

    let mut escapes = merged.clone();
    escapes.outputs[0].name = "../other.vortex".to_string();
    assert!(refused(&pair.commit(&escapes).await).contains("is not a data file"));

    let mut resized = merged.clone();
    resized.outputs[0].size += 1;
    assert!(refused(&pair.commit(&resized).await).contains("bytes in storage"));

    let data = pair
        .writer
        .table
        .data_files_prefix(&merged.snapshot_id)
        .expect("a data prefix")
        .expect("in a store");
    let file = crate::object_child(&data, &merged.outputs[0].name);
    pair.bucket.head(&file).await.expect("the merged file");
    pair.bucket
        .delete(&file)
        .await
        .expect("remove the merged file");
    assert!(refused(&pair.commit(&merged).await).ends_with("is not in storage"));

    assert_eq!(pair.live(), before, "nothing was committed");
    assert!(!pair.writer.table.leaves_merge_to_other_instances());
    pair.assert_rows().await;
    assert_eq!(pair.replica_outcomes(), [CompactionOutcome::Failed; 4]);
}

/// The replica reads the head after the hand-out, so it applies a delete the
/// writer committed just before, however old the view its queries may serve.
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_with_an_old_view_merges_the_writers_latest_deletes() {
    let mut pair = Pair::with_batches("handed_out_old_view", 9).await;
    pair.replica.rows(pair.name).await;
    pair.replica
        .table
        .set_replica_view_lag(Duration::from_secs(600));
    pair.delete(0, 30).await;
    let merge = pair.hand_out().await;
    let merged = pair.merge(&merge).await;
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    pair.replica.table.set_replica_view_lag(Duration::ZERO);
    pair.assert_rows().await;
}

/// Two instances ask at once: no snapshot is handed to both.
#[tokio::test(flavor = "multi_thread")]
async fn two_instances_never_take_the_same_snapshot() {
    let pair = Pair::with_batches("handed_out_twice", 9).await;
    let (first, second) = tokio::join!(
        pair.writer.table.hand_out_merge(),
        pair.writer.table.hand_out_merge()
    );
    let taken: Vec<String> = [first, second]
        .into_iter()
        .filter_map(|merge| merge.expect("hand out"))
        .flat_map(|merge| merge.inputs)
        .map(|input| input.snapshot_id)
        .collect();
    assert!(taken.len() >= 2, "one of them took a merge");
    assert_eq!(taken.iter().collect::<BTreeSet<_>>().len(), taken.len());
}

/// Only the writer hands out and commits, and only a replica merges.
#[tokio::test(flavor = "multi_thread")]
async fn each_side_refuses_the_others_part() {
    let pair = Pair::with_batches("handed_out_sides", 9).await;
    let merge = pair.hand_out().await;
    let merged = pair.merge(&merge).await;
    let replica = &pair.replica.table;
    assert!(replica.hand_out_merge().await.expect("ask").is_none());
    assert_eq!(
        replica
            .commit_handed_out_merge(&merged)
            .await
            .expect("definite"),
        MergeCommitOutcome::NotWriter
    );
    assert!(
        pair.writer
            .table
            .run_handed_out_merge(merge)
            .await
            .expect("run")
            .is_none()
    );
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    pair.assert_rows().await;
}

/// A delete that surfaces between the merge's cutoff and an input's threshold did
/// not apply to that input, and would to the merged rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_an_input_was_exempt_from_overtakes_the_merge() {
    let pair = Pair::with_batches("handed_out_exempt", 9).await;
    let before = pair.live();
    let merge = pair.hand_out().await;
    let mut merged = pair.merge(&merge).await;
    let thresholds: Vec<i64> = merge.inputs.iter().map(|input| input.threshold).collect();
    let oldest = *thresholds.iter().min().expect("inputs");
    let newest = *thresholds.iter().max().expect("inputs");
    let deletes = pair.writer.table.pk_deletion_snapshot();
    assert!(
        deletes.holds_delete_between(oldest, newest),
        "later upserts deleted keys of the oldest input"
    );
    assert!(!deletes.holds_delete_between(newest, newest));
    merged.cutoff = oldest;
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Overtaken);
    assert_eq!(pair.live(), before);
    pair.assert_rows().await;
}
