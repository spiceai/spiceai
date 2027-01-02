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

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize};

use arrow::array::{AsArray, Int64Array, RecordBatch};
use arrow::datatypes::Int64Type;
use arrow_schema::{DataType, Field, Schema};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::prelude::SessionContext;
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use object_store_sim::Op;
use object_store_sim::fault::{Fault, FaultStore};

use super::*;
use crate::catalog::MetadataCatalog;
use crate::metadata::{CreateTableOptions, ObjectStoreConfig, VortexConfig};
use crate::metastore::object_native::{
    Access, NativeCatalogConfig, ObjectNativeCatalog, new_dataset_folder,
};
use crate::optimizer_rules::CayenneFileAggregateCacheRewriter;
use crate::provider::maintenance_metrics::recorded_compactions;
use crate::provider::partition_key::PartitionKeyField;
use crate::provider::table::CayenneTableProviderBuilder;
use crate::provider::uncommitted_files::WrittenFileRecord;
use crate::provider::{StagedBatch, StagedBatchId, StagedCommit};

const LOCATION: &str = "s3://bucket/state/cayenne/v1";

struct Instance {
    ctx: SessionContext,
    table: Arc<CayenneTableProvider>,
}

struct Pair {
    name: &'static str,
    bucket: Arc<dyn ObjectStore>,
    /// `bucket`, to fail its requests.
    faults: Arc<FaultStore>,
    data_url: String,
    writer: Instance,
    replica: Instance,
    /// What the writes so far leave, by key.
    expected: BTreeMap<i64, i64>,
}

async fn open_catalog(bucket: &Arc<dyn ObjectStore>, access: Access) -> Arc<ObjectNativeCatalog> {
    let config = NativeCatalogConfig {
        access,
        ..NativeCatalogConfig::default()
    };
    open_catalog_with(bucket, config).await
}

async fn open_catalog_with(
    bucket: &Arc<dyn ObjectStore>,
    config: NativeCatalogConfig,
) -> Arc<ObjectNativeCatalog> {
    let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
        Arc::clone(bucket),
        Path::from("state/cayenne/v1/catalog"),
        LOCATION,
        config,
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
        // Tests that share a process would skip a bake while another test's runs.
        let slot = Arc::new(tokio::sync::Semaphore::new(1));
        *table.compaction_lock.bake_slot_override.lock() = Some(slot);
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

    /// The values of `v` in the order the table's files hold them.
    async fn stored_values(&self, name: &str) -> Vec<i64> {
        let batches = self
            .ctx
            .sql(&format!("SELECT v FROM {name}"))
            .await
            .expect("plan the query")
            .collect()
            .await
            .expect("query");
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("int64")
                    .values()
                    .to_vec()
            })
            .collect()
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
        Self::compacting_every(name, batches, 600_000).await
    }

    /// `interval_ms` is the periodic compactor's, 0 for none.
    async fn compacting_every(name: &'static str, batches: i64, interval_ms: u64) -> Self {
        let config = VortexConfig {
            compaction_background_interval_ms: interval_ms,
            ..VortexConfig::default()
        };
        Self::configured(name, batches, config).await
    }

    /// A table whose bake is due once its index holds 100 deletes.
    async fn with_a_bake_due(name: &'static str, interval_ms: u64) -> Self {
        let config = VortexConfig {
            compaction_background_interval_ms: interval_ms,
            bake_deletion_index_trigger: 100,
            ..VortexConfig::default()
        };
        let pair = Self::configured(name, 9, config).await;
        assert!(pair.writer.table.bake_owed_now(), "a bake is due");
        pair
    }

    /// Every write is a data file, whatever `config` says.
    async fn configured(name: &'static str, batches: i64, config: VortexConfig) -> Self {
        let config = VortexConfig {
            inline_max_rows: 0,
            inline_max_bytes: 0,
            ..config
        };
        Self::laid_out(name, batches, config).await
    }

    async fn laid_out(name: &'static str, batches: i64, config: VortexConfig) -> Self {
        Self::laid_out_with(name, batches, config, NativeCatalogConfig::default()).await
    }

    /// `native` configures the writer's catalog.
    async fn laid_out_with(
        name: &'static str,
        batches: i64,
        config: VortexConfig,
        native: NativeCatalogConfig,
    ) -> Self {
        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let bucket = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let catalog = open_catalog_with(&bucket, native).await;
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
                vortex_config: config,
            })
            .await
            .expect("create the writer's table");
        let writer = Instance::new(name, ctx, written);
        assert!(
            writer
                .table
                .hand_out_merge(None, true, true)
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
            faults,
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
            .hand_out_merge(None, true, true)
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

    /// Waits until the writer merged the inputs of `merge`.
    async fn assert_leaves(&self, merge: &HandedOutMerge) {
        tokio::time::timeout(Duration::from_secs(20), async {
            while merge
                .inputs
                .iter()
                .any(|input| self.live().contains(&input.snapshot_id))
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the writer merges the snapshots itself");
    }

    /// Waits for the maintenance the writes queued, whose passes would merge what
    /// an instance gave back.
    async fn drain_writes_maintenance(&self) {
        let table = &self.writer.table;
        table
            .flush_pending_maintenance()
            .await
            .expect("drain the writes' maintenance");
        table
            .manifest_rebuild_pending
            .store(false, Ordering::Release);
        tokio::time::timeout(Duration::from_secs(30), async {
            // The rebuild first: it can still schedule a pass.
            while table
                .manifest_rebuild_retry_scheduled
                .load(Ordering::SeqCst)
                || table.post_write_compaction_state.load(Ordering::SeqCst)
                    != super::super::COALESCED_TASK_IDLE
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the writes' passes end");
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
        self.outcomes(CompactionKind::ProtectedSubset)
    }

    fn outcomes(&self, of: CompactionKind) -> Vec<CompactionOutcome> {
        recorded_compactions::take(self.name)
            .into_iter()
            .filter(|(kind, _)| *kind == of)
            .map(|(_, outcome)| outcome)
            .filter(|outcome| !outcome.as_str().starts_with("declined_"))
            .collect()
    }

    async fn trigger(&self) {
        super::super::super::compaction::CompactionRunner::run_compaction_trigger(
            self.writer.table.as_ref(),
        )
        .await
        .expect("a pass");
    }

    /// Runs the merges handed out so far out of time.
    fn expire_all(&self) {
        let table = &self.writer.table;
        for assigned in table.handed_out_merges.lock().assigned.values_mut() {
            assigned.expires_at = Instant::now();
        }
        table.expire_handed_out_merges();
    }

    /// Hands out a bake that no instance returns in time.
    async fn lose_a_bake(&self) -> HandedOutMerge {
        let merge = self.hand_out().await;
        assert!(merge.bake);
        self.expire_all();
        merge
    }

    async fn inline_rows(&self) -> i64 {
        let table = &self.writer.table;
        let stats = table.catalog.get_inlined_data_stats(table.table_id()).await;
        stats.expect("read the inline rows").record_count
    }

    fn deletes_held(&self) -> usize {
        self.writer.table.pk_deletion_snapshot().delete_len()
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
        merged.rows_deleted > 0,
        "the merge leaves out superseded rows, so it proves it applies deletes"
    );
    pair.upsert(20, 40, 100).await;
    pair.delete(80, 89).await;
    let claims_at_release = Arc::new(AtomicUsize::new(usize::MAX));
    let table = &pair.writer.table;
    // The hook is for the commit's release of the lock, not for a write's pass.
    table
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");
    *table.compaction_lock.release_hook.lock() = Some(Box::new({
        let claims = Arc::clone(&table.protected_merge_claims);
        let seen = Arc::clone(&claims_at_release);
        move || seen.store(claims.lock().view().len(), Ordering::SeqCst)
    }));
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    assert_eq!(
        claims_at_release.load(Ordering::SeqCst),
        0,
        "the claim is released before the compaction lock, whose release asks for the next merge"
    );
    let live = pair.live();
    assert!(live.contains(&merged.id) && live.is_disjoint(&inputs));
    pair.assert_rows().await;
    assert_eq!(
        pair.commit(&merged).await,
        MergeCommitOutcome::AlreadyCommitted
    );
    pair.assert_rows().await;
    assert_eq!(pair.replica_outcomes(), [CompactionOutcome::Committed]);
}

/// A merge that leaves no row commits as an empty snapshot, which a later merge
/// takes as an input: neither waits for the claim to run out.
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_that_leaves_no_row_commits() {
    let mut pair = Pair::with_batches("handed_out_no_rows", 9).await;
    pair.delete(0, 10_000).await;
    let merge = pair.hand_out().await;
    let merged = pair.merge(&merge).await;
    assert_eq!((merged.rows_written, merged.outputs.len()), (0, 0));
    assert!(merged.rows_deleted > 0);
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    pair.assert_rows().await;
    let empty = merged.id;
    assert!(pair.live().contains(&empty));
    for batch in 0..9 {
        pair.upsert(batch * 50, batch * 50 + 99, batch).await;
    }
    let merge = pair.hand_out().await;
    assert!(
        merge.inputs.iter().any(|input| input.snapshot_id == empty),
        "the empty snapshot is an input"
    );
    let merged = pair.merge(&merge).await;
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    assert!(!pair.live().contains(&empty));
    pair.assert_rows().await;
}

/// While an instance asks, the writer leaves the merge, and it merges what an
/// instance took and did not return in time. A late return then changes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn the_writer_merges_what_was_not_returned_in_time() {
    let pair = Pair::with_batches("handed_out_expires", 9).await;
    assert!(pair.writer.table.leaves_merge_to_other_instances());
    let merge = pair.hand_out().await;
    let merged = pair.merge(&merge).await;
    for assigned in pair
        .writer
        .table
        .handed_out_merges
        .lock()
        .assigned
        .values_mut()
    {
        assigned.expires_at = Instant::now();
    }
    assert!(!pair.writer.table.leaves_merge_to_other_instances());
    assert!(
        pair.writer
            .table
            .hand_out_merge(None, true, true)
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
        [CompactionOutcome::Expired, CompactionOutcome::Committed,],
        "the late return is counted once, as expired"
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

/// A merge that is not the one handed out, or whose files or rows are not what
/// it declares, does not commit, and its inputs go to the writer.
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_that_does_not_match_its_inputs_or_files_is_refused() {
    let pair = Pair::with_batches("handed_out_invalid", 9).await;
    let before = pair.live();
    let merge = pair.hand_out().await;
    let merged = pair.merge(&merge).await;
    let read = merged.rows_written + merged.rows_deleted;
    let handed_out = &pair.writer.table.handed_out_merges;

    // The writer's own pass, which each refusal asks for, does not run.
    let table = &pair.writer.table;
    table
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");
    table
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_RUNNING, Ordering::SeqCst);

    let data = pair
        .writer
        .table
        .data_files_prefix(&merged.id)
        .expect("a data prefix")
        .expect("in a store");
    let file = crate::object_child(&data, &merged.outputs[0].name);
    pair.bucket.head(&file).await.expect("the merged file");

    let mut raised = merged.clone();
    raised.cutoff += 1;
    let mut other_inputs = merged.clone();
    other_inputs.input_ids.pop();
    let mut short = merged.clone();
    short.rows_deleted -= 1;
    let mut lost_file = merged.clone();
    let extra = 5;
    lost_file.rows_written += extra;
    lost_file.rows_deleted -= extra;
    let mut escapes = merged.clone();
    escapes.outputs[0].name = "../other.vortex".to_string();
    let mut resized = merged.clone();
    resized.outputs[0].size += 1;
    let cases = [
        (
            raised,
            "it is not the merge that was handed out".to_string(),
        ),
        (
            other_inputs,
            "it is not the merge that was handed out".to_string(),
        ),
        (
            short,
            format!("it read {} rows, and its snapshots hold {read}", read - 1),
        ),
        (
            lost_file,
            format!(
                "its files hold {} rows, and it wrote {}",
                merged.rows_written,
                merged.rows_written + extra
            ),
        ),
        (escapes, "is not a data file".to_string()),
        (resized, "bytes in storage".to_string()),
    ];
    for (case, reason) in &cases {
        // Refusing ends the merge: each case is a return of its own.
        let cutoff = merge.cutoff;
        let input_ids = merged.input_ids.clone();
        let outcome = pair.commit(case).await;
        assert!(refused(&outcome).contains(reason.as_str()), "{outcome:?}");
        let mut handed_out = handed_out.lock();
        assert!(!handed_out.assigned.contains_key(&merged.id));
        assert!(
            merged
                .input_ids
                .iter()
                .all(|id| handed_out.writers.snapshots.contains(id))
        );
        handed_out.assigned.insert(
            merged.id.clone(),
            Assigned {
                claim: None,
                input_ids,
                cutoff,
                bake_prefix: None,
                files: None,
                expires_at: Instant::now(),
                counted: true,
                committing: false,
            },
        );
    }
    pair.bucket
        .delete(&file)
        .await
        .expect("remove the merged file");
    assert!(refused(&pair.commit(&merged).await).ends_with("is not in storage"));
    let forgotten = pair.writer.table.commit_handed_out_merge(&merged).await;
    let error = forgotten.expect_err("no definite answer").to_string();
    assert!(error.contains("has no record of it"), "{error}");

    assert_eq!(pair.live(), before, "nothing was committed");
    assert!(!pair.writer.table.leaves_merge_to_other_instances());
    pair.assert_rows().await;
    assert_eq!(pair.replica_outcomes(), [CompactionOutcome::Failed]);
}

/// A return that comes while the first one commits may not be told that the
/// merge did not commit.
#[tokio::test(flavor = "multi_thread")]
async fn a_return_during_the_commit_of_another_gets_no_definite_answer() {
    let pair = Pair::with_batches("handed_out_duplicate", 9).await;
    let merge = pair.hand_out().await;
    let merged = pair.merge(&merge).await;
    let table = &pair.writer.table;
    let whole_table = table.compaction_lock.lock.write().await;
    let first = tokio::spawn({
        let table = Arc::clone(table);
        let merged = merged.clone();
        async move { table.commit_handed_out_merge(&merged).await }
    });
    tokio::time::timeout(Duration::from_secs(30), async {
        while !table.handed_out_merges.lock().assigned[&merged.id].committing {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the first return starts committing");
    let second = tokio::time::timeout(
        Duration::from_secs(30),
        table.commit_handed_out_merge(&merged),
    )
    .await
    .expect("answered without waiting for the first");
    let error = second.expect_err("no definite answer").to_string();
    assert!(error.contains("it is being committed"), "{error}");
    {
        let mut handed_out = table.handed_out_merges.lock();
        for assigned in handed_out.assigned.values_mut() {
            assigned.expires_at = Instant::now();
        }
        assert_eq!(handed_out.expire(Instant::now()), []);
        assert_eq!(
            handed_out.next_expiry(),
            None,
            "a merge being committed does not run out, so nothing wakes for it"
        );
    }
    drop(whole_table);
    let first = first.await.expect("join").expect("a definite outcome");
    assert_eq!(first, MergeCommitOutcome::Committed);
    assert_eq!(
        pair.commit(&merged).await,
        MergeCommitOutcome::AlreadyCommitted
    );
    pair.assert_rows().await;
}

/// A commit that fails gives the inputs back at once: the instance does not
/// send the merge again, and a held claim would keep others from being merged.
#[tokio::test(flavor = "multi_thread")]
async fn a_return_whose_commit_stops_leaves_the_merge_to_the_writer() {
    let pair = Pair::with_batches("handed_out_stopped", 9).await;
    let merge = pair.hand_out().await;
    let merged = pair.merge(&merge).await;
    let table = &pair.writer.table;
    let whole_table = table.compaction_lock.lock.write().await;
    let stopped = tokio::time::timeout(
        Duration::from_millis(50),
        table.commit_handed_out_merge(&merged),
    )
    .await;
    assert!(stopped.is_err(), "it waits for the lock");
    drop(whole_table);
    assert_eq!(table.protected_merge_claims.lock().view().len(), 0);
    assert!(!table.leaves_merge_to_other_instances());
    assert_eq!(
        pair.commit(&merged).await,
        MergeCommitOutcome::Committed,
        "sent again before the writer merged the inputs"
    );
    pair.assert_rows().await;
}

/// Not committed after its time ran out, a merge still goes to the writer when no
/// timer or write runs a pass.
#[tokio::test(flavor = "multi_thread")]
async fn a_return_that_does_not_commit_has_the_writer_merge_its_inputs() {
    for (name, overtaken) in [
        ("handed_out_refused_idle", false),
        ("handed_out_overtaken_idle", true),
    ] {
        let pair = Pair::compacting_every(name, 9, 0).await;
        let merge = pair.hand_out().await;
        let mut merged = pair.merge(&merge).await;
        let table = &pair.writer.table;
        pair.drain_writes_maintenance().await;
        // Later upserts deleted keys of the oldest input, after this cutoff.
        let oldest = merge.inputs.iter().map(|input| input.threshold).min();
        let oldest = oldest.expect("inputs");
        for assigned in table.handed_out_merges.lock().assigned.values_mut() {
            assigned.expires_at = Instant::now();
            if overtaken {
                assigned.cutoff = oldest;
            }
        }
        table.expire_handed_out_merges();
        assert_eq!(table.protected_merge_claims.lock().view().len(), 0);
        assert!(
            merge
                .inputs
                .iter()
                .all(|input| pair.live().contains(&input.snapshot_id)),
            "no pass of the writes' merged them"
        );
        if overtaken {
            merged.cutoff = oldest;
            assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Overtaken);
        } else {
            merged.rows_deleted -= 1;
            refused(&pair.commit(&merged).await);
        }
        pair.assert_leaves(&merge).await;
        pair.assert_rows().await;
    }
}

/// Without a periodic compactor or another write, the writer still merges what
/// an instance took and did not return.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_without_a_timer_takes_a_lost_merge_back() {
    let pair = Pair::compacting_every("handed_out_no_timer", 9, 0).await;
    let before = pair.live();
    let merge = pair.hand_out().await;
    let table = &pair.writer.table;
    assert_eq!(
        table.merge_hand_out_interval(),
        SHORTEST_INTERVAL,
        "the interval other instances are given"
    );
    pair.drain_writes_maintenance().await;
    let soon = Instant::now() + Duration::from_millis(500);
    for assigned in table.handed_out_merges.lock().assigned.values_mut() {
        assigned.expires_at = soon;
    }
    table.wake_for_handed_out_merges(soon);
    assert!(before.is_subset(&pair.live()), "nothing merged them before");
    pair.assert_leaves(&merge).await;
    pair.assert_rows().await;
}

/// A compactor tuned to a short interval still leaves another instance the time
/// to ask and to merge.
#[tokio::test(flavor = "multi_thread")]
async fn a_short_interval_leaves_instances_time_to_ask() {
    let pair = Pair::compacting_every("handed_out_short_interval", 0, 2_000).await;
    assert_eq!(
        pair.writer.table.merge_hand_out_interval(),
        SHORTEST_INTERVAL
    );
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
        pair.writer.table.hand_out_merge(None, true, true),
        pair.writer.table.hand_out_merge(None, true, true)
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
    assert!(
        replica
            .hand_out_merge(None, true, true)
            .await
            .expect("ask")
            .is_none()
    );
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
    assert!(!deletes.holds_delete_between(i64::MAX - 1, i64::MAX));
    merged.cutoff = oldest;
    for assigned in pair
        .writer
        .table
        .handed_out_merges
        .lock()
        .assigned
        .values_mut()
    {
        assigned.cutoff = oldest;
    }
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Overtaken);
    assert_eq!(pair.live(), before);
    pair.assert_rows().await;
}

/// A replica runs the bake that is due, and the writer commits it and prunes the
/// deletes it applied. Those of the newer snapshots, and those that came
/// meanwhile, stay.
#[tokio::test(flavor = "multi_thread")]
async fn a_replicas_bake_commits_and_the_writer_prunes() {
    let mut pair = Pair::with_a_bake_due("handed_out_bake", 600_000).await;
    let mut oldest_first: Vec<String> = pair.live().into_iter().collect();
    oldest_first.truncate(oldest_first.len() - pair.writer.table.bake_keep_recent_snapshots());
    let merge = pair.hand_out().await;
    let inputs: Vec<String> = merge
        .inputs
        .iter()
        .map(|input| input.snapshot_id.clone())
        .collect();
    assert_eq!(inputs, oldest_first, "the whole prefix a local bake takes");
    let merged = pair.merge(&merge).await;
    pair.upsert(20, 40, 100).await;
    pair.delete(80, 89).await;
    let held = pair.deletes_held();
    let newest = pair.writer.table.deletion_index_max_sequence();
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    let left = pair.deletes_held();
    assert!(left > 0 && left < held, "pruned {held} deletes to {left}");
    assert_eq!(pair.writer.table.deletion_index_max_sequence(), newest);
    pair.assert_rows().await;
    assert_eq!(
        pair.commit(&merged).await,
        MergeCommitOutcome::AlreadyCommitted
    );
    assert_eq!(
        pair.outcomes(CompactionKind::Bake),
        [CompactionOutcome::Committed]
    );
}

/// A bake that comes back with a live snapshot older than its prefix commits, and
/// prunes nothing: a delete it would drop may hide a row of that snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn a_returned_bake_prunes_nothing_that_a_live_snapshot_may_need() {
    let pair = Pair::with_a_bake_due("handed_out_bake_unclean", 600_000).await;
    let merge = pair.hand_out().await;
    let merged = pair.merge(&merge).await;
    let table = &pair.writer.table;
    let newest = table.deletion_index_max_sequence().expect("deletes");
    for assigned in table.handed_out_merges.lock().assigned.values_mut() {
        // Above rows of the snapshots the bake left.
        assigned.bake_prefix = Some(newest);
    }
    let held = pair.deletes_held();
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    assert_eq!(pair.deletes_held(), held);
    pair.assert_rows().await;
}

/// The writer prunes as many deletes after a bake a replica ran with a small write
/// stored inline as without one, and no row a delete hides in that write comes back.
#[tokio::test(flavor = "multi_thread")]
async fn a_returned_bake_prunes_past_the_rows_stored_inline() {
    let mut left = Vec::new();
    for (name, small_write) in [
        ("handed_out_bake_files_only", false),
        ("handed_out_bake_inline_rows", true),
    ] {
        let config = VortexConfig {
            compaction_background_interval_ms: 600_000,
            bake_deletion_index_trigger: 100,
            inline_max_rows: 20,
            inline_max_bytes: 1 << 20,
            ..VortexConfig::default()
        };
        let mut pair = Pair::laid_out(name, 2, config).await;
        let table = Arc::clone(&pair.writer.table);
        if small_write {
            pair.upsert(10_000, 10_005, 1).await;
            pair.key_delete(10_000..10_002).await;
            assert_eq!(pair.inline_rows().await, 6, "the delete hides two of them");
        }
        for batch in 2..9 {
            pair.upsert(batch * 50, batch * 50 + 99, batch).await;
        }
        let merge = pair.hand_out().await;
        assert!(merge.bake);
        let merged = pair.merge(&merge).await;
        if small_write {
            // Newer than what the bake applied, so this delete stays.
            pair.key_delete(10_002..10_003).await;
        }
        assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
        left.push(pair.deletes_held() - usize::from(small_write));
        assert_eq!(pair.inline_rows().await, if small_write { 3 } else { 0 });
        pair.assert_rows().await;
        table.drain_orphan_dv_sweep(0).await;
        pair.assert_rows().await;
    }
    assert!(left[0] > 0, "the newest snapshots keep their deletes");
    assert_eq!(
        left[0], left[1],
        "deletes left without and with inline rows"
    );
}

impl Pair {
    /// A table with six rows of one small write stored inline, from which a bake is due.
    async fn with_inline_rows(name: &'static str, native: NativeCatalogConfig) -> Self {
        Self::with_inline_rows_merging_at(name, native, 5).await
    }

    /// A size-tier merge is due at `runs` snapshots.
    async fn with_inline_rows_merging_at(
        name: &'static str,
        native: NativeCatalogConfig,
        runs: usize,
    ) -> Self {
        let config = VortexConfig {
            compaction_background_interval_ms: 600_000,
            compaction_trigger_protected_snapshots: runs,
            bake_deletion_index_trigger: 100,
            inline_max_rows: 20,
            inline_max_bytes: 1 << 20,
            ..VortexConfig::default()
        };
        let mut pair = Self::laid_out_with(name, 2, config, native).await;
        pair.upsert(10_000, 10_005, 1).await;
        for batch in 2..9 {
            pair.upsert(batch * 50, batch * 50 + 99, batch).await;
        }
        assert_eq!(pair.inline_rows().await, 6, "the small write is inline");
        pair
    }

    /// The writer's commits get no answer from now on, whether the next one `lands` or not.
    fn lose_answers(&self, lands: bool) {
        let is_head = |path: &Path| path.filename() == Some("head");
        if lands {
            self.faults.arm(Op::Cas, is_head, Fault::DropResponse);
        } else {
            self.faults.fail_while(Op::Cas, is_head);
        }
        self.faults.fail_while(Op::Get, is_head);
    }

    /// The store answers again, and the writer has read its state back.
    async fn answer_again(&self) {
        self.faults.clear_rules();
        let catalog = self.writer.table.catalog();
        let native = catalog.as_any().downcast_ref::<ObjectNativeCatalog>();
        let native = native.expect("the object-native catalog");
        tokio::time::timeout(Duration::from_secs(30), async {
            while native.is_reading_back(self.name) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the log reads its state back");
    }

    /// Deletes rows by key, which leaves those stored inline where they are.
    async fn key_delete(&mut self, ids: std::ops::Range<i64>) {
        let keys = ids.clone().map(datafusion_expr::lit).collect();
        let filter = datafusion_expr::col("id").in_list(keys, false);
        let deleted = self.writer.table.delete_from_cdc_fast(&[filter]).await;
        assert!(deleted.expect("delete").is_some(), "a key delete");
        self.expected.retain(|id, _| !ids.contains(id));
    }

    /// Stages an update of the inline row 10005, which a settle waits for.
    async fn stage_inline_update(&mut self) -> crate::provider::table::CayenneCdcWrite {
        let update = self.stage_update(10_005..10_105).await;
        assert!(
            self.writer.table.inline_changes_unpublished(),
            "the settle has to wait for the update"
        );
        update
    }

    /// Stages an update of `ids` that no reader sees until it is finished.
    async fn stage_update(
        &mut self,
        ids: std::ops::Range<i64>,
    ) -> crate::provider::table::CayenneCdcWrite {
        let table = Arc::clone(&self.writer.table);
        let ids: Vec<i64> = ids.collect();
        let rows = RecordBatch::try_new(
            table.table_schema(),
            vec![
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(Int64Array::from(vec![2; ids.len()])),
            ],
        )
        .expect("a batch");
        let rows =
            RecordBatchStreamAdapter::new(table.table_schema(), futures::stream::iter([Ok(rows)]));
        let update = table
            .write_cdc_append_stream(Box::pin(rows), &SessionContext::new().task_ctx())
            .await
            .expect("stage an update");
        self.expected.extend(ids.into_iter().map(|id| (id, 2)));
        update
    }

    /// Commits `bake` until it waits for a staged update to publish.
    async fn commit_until_it_settles(
        &mut self,
        bake: &MergedSnapshot,
    ) -> (
        crate::provider::table::CayenneCdcWrite,
        tokio::task::JoinHandle<Result<MergeCommitOutcome>>,
    ) {
        let update = self.stage_inline_update().await;
        let table = Arc::clone(&self.writer.table);
        let commit = tokio::spawn({
            let (table, bake) = (Arc::clone(&table), bake.clone());
            async move { table.commit_handed_out_merge(&bake).await }
        });
        let committing = || {
            let handed_out = table.handed_out_merges.lock();
            handed_out.assigned.get(&bake.id).map(|it| it.committing)
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            while committing() != Some(true) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the bake's commit starts");
        tokio::time::sleep(Duration::from_millis(100)).await;
        (update, commit)
    }
}

/// A returned bake that waits for a staged update to publish, to settle the inline
/// rows, keeps no other returned merge waiting, of its dataset or of another, and
/// then commits.
#[tokio::test(flavor = "multi_thread")]
async fn a_returned_bake_settles_inline_rows_beside_other_merges() {
    let trio = Trio::with_batches("small_files_beside_a_settle", 8).await;
    let small_files = trio.hand_out().await.expect("a merge is due");
    let small_files = trio.merge(0, &small_files).await;
    let mut pair =
        Pair::with_inline_rows("handed_out_bake_settles", NativeCatalogConfig::default()).await;
    let bake = pair.hand_out().await;
    assert!(bake.bake);
    for batch in 0..6 {
        let first = 1000 + batch * 50;
        pair.upsert(first, first + 99, 10 + batch).await;
    }
    let other = pair.hand_out().await;
    assert!(!other.bake);
    let (bake, other) = (pair.merge(&bake).await, pair.merge(&other).await);
    let (update, commit) = pair.commit_until_it_settles(&bake).await;
    let beside = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(trio.commit(&small_files), pair.commit(&other))
    });
    assert_eq!(
        beside
            .await
            .expect("the waiting bake holds up another merge"),
        (MergeCommitOutcome::Committed, MergeCommitOutcome::Committed)
    );
    assert!(!commit.is_finished(), "the bake waits for the update");
    update.finish().await.expect("publish the update");
    let held = pair.deletes_held();
    let outcome = commit.await.expect("join").expect("a definite outcome");
    assert_eq!(outcome, MergeCommitOutcome::Committed);
    assert!(pair.deletes_held() < held, "the writer pruned");
    pair.assert_rows().await;
    trio.assert_rows().await;
}

/// The writer's own bake that waits for a staged update to publish, to settle the
/// inline rows, keeps no returned merge of its dataset waiting, and then prunes.
#[tokio::test(flavor = "multi_thread")]
async fn the_writers_bake_settles_inline_rows_beside_returned_merges() {
    let config = VortexConfig {
        compaction_background_interval_ms: 600_000,
        compaction_trigger_protected_snapshots: 5,
        bake_deletion_index_trigger: 100_000,
        inline_max_rows: 20,
        inline_max_bytes: 1 << 20,
        ..VortexConfig::default()
    };
    let mut pair = Pair::laid_out("own_bake_settles", 2, config).await;
    pair.upsert(10_000, 10_005, 1).await;
    for batch in 2..9 {
        pair.upsert(batch * 50, batch * 50 + 99, batch).await;
    }
    pair.key_delete(10_000..10_002).await;
    let returned = pair.hand_out().await;
    assert!(!returned.bake);
    let returned = pair.merge(&returned).await;
    for batch in 0..8 {
        pair.upsert(batch * 50, batch * 50 + 99, 20 + batch).await;
    }
    pair.drain_writes_maintenance().await;

    let update = pair.stage_inline_update().await;
    let table = Arc::clone(&pair.writer.table);
    let bake = tokio::spawn(async move { table.bake_seq_prefix_protected_snapshots().await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let committed = tokio::time::timeout(Duration::from_secs(3), pair.commit(&returned)).await;
    assert_eq!(
        committed.expect("the waiting bake holds up a returned merge"),
        MergeCommitOutcome::Committed
    );
    assert!(!bake.is_finished(), "the bake waits for the update");
    update.finish().await.expect("publish the update");
    let held = pair.deletes_held();
    assert!(bake.await.expect("join").expect("bake"), "the bake commits");
    assert_eq!(
        pair.inline_rows().await,
        4,
        "only the rows of the key delete leave the inline entry"
    );
    assert!(pair.deletes_held() < held, "the bake pruned");
    pair.assert_rows().await;
}

/// The writer's bake of a few snapshots that have all aged out settles the inline rows
/// too, so it prunes the deletes a row written inline before them would keep.
#[tokio::test(flavor = "multi_thread")]
async fn a_bake_of_an_aged_tail_settles_the_inline_rows() {
    let age = Duration::from_secs(3);
    let config = VortexConfig {
        compaction_background_interval_ms: 600_000,
        compaction_trigger_protected_snapshots: 100,
        compaction_trigger_snapshot_age_ms: 3_000,
        bake_deletion_index_trigger: 100_000,
        inline_max_rows: 20,
        inline_max_bytes: 1 << 20,
        ..VortexConfig::default()
    };
    let mut pair = Pair::laid_out("aged_tail_settles", 2, config).await;
    pair.upsert(10_000, 10_005, 1).await;
    pair.upsert(100, 199, 2).await;
    pair.key_delete(10_000..10_002).await;
    pair.upsert(150, 249, 3).await;
    pair.drain_writes_maintenance().await;
    let table = Arc::clone(&pair.writer.table);
    let held = pair.deletes_held();
    assert!(held > 0, "the bake has deletes to prune");
    tokio::time::sleep(age + Duration::from_millis(200)).await;
    let snapshots = table.protected_snapshots.load().len();
    assert!(
        (2..table.bake_keep_recent_snapshots() + 2).contains(&snapshots),
        "{snapshots} snapshots are too few for a bake that keeps recent ones"
    );
    let baked = table.bake_seq_prefix_protected_snapshots().await;
    assert!(baked.expect("bake"), "the bake commits");
    assert_eq!(pair.inline_rows().await, 4, "the deleted rows left");
    assert_eq!(pair.deletes_held(), 0, "of {held}");
    pair.assert_rows().await;
}

/// An update staged once a bake is handed out, and overtaken by a later write, still
/// replaces its rows in the bake: staged while the other instance merges, or while the
/// returned bake waits to settle the inline rows (#18647).
#[tokio::test(flavor = "multi_thread")]
async fn a_returned_bake_applies_the_deletes_of_an_overtaken_update() {
    for (name, in_settle) in [
        ("handed_out_bake_overtaken", false),
        ("handed_out_bake_overtaken_settle", true),
    ] {
        let mut pair = Pair::with_inline_rows(name, NativeCatalogConfig::default()).await;
        pair.drain_writes_maintenance().await;
        let bake = pair.hand_out().await;
        assert!(bake.bake);
        let (awaited, overtaken) = if in_settle {
            let merged = pair.merge(&bake).await;
            let awaited = pair.commit_until_it_settles(&merged).await;
            (Some(awaited), pair.stage_update(100..200).await)
        } else {
            (None, pair.stage_update(100..200).await)
        };
        pair.upsert(300, 340, 3).await;
        let outcome = if let Some((update, commit)) = awaited {
            assert!(!commit.is_finished(), "the bake waits for the update");
            update.finish().await.expect("publish the awaited update");
            commit.await.expect("join").expect("a definite outcome")
        } else {
            let merged = pair.merge(&bake).await;
            pair.commit(&merged).await
        };
        assert_eq!(outcome, MergeCommitOutcome::Committed, "{name}");
        overtaken.finish().await.expect("publish the overtaken one");
        pair.assert_rows().await;
    }
}

/// The writer's bake that finds the compaction lock held once it settled runs when the
/// lock is freed soon. If it is not, the bake gives up, and the next trigger runs it.
#[tokio::test(flavor = "multi_thread")]
async fn a_settled_bake_tries_for_a_held_compaction_lock() {
    for (name, freed_soon) in [("own_bake_retries", true), ("own_bake_gives_up", false)] {
        // No size-tier merge, which would take the snapshots before the bake.
        let native = NativeCatalogConfig::default();
        let mut pair = Pair::with_inline_rows_merging_at(name, native, 1_000_000).await;
        pair.drain_writes_maintenance().await;
        let table = Arc::clone(&pair.writer.table);
        // No other instance asks for merges, so the writer bakes.
        table.handed_out_merges.lock().last_asked = None;
        let update = pair.stage_inline_update().await;
        let mut trigger = Box::pin(pair.trigger());
        assert!(
            tokio::time::timeout(Duration::from_millis(500), &mut trigger)
                .await
                .is_err(),
            "the bake waits to settle"
        );
        let running_merge = table.compaction_lock_shared().await;
        update.finish().await.expect("publish the update");
        let held = pair.deletes_held();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), &mut trigger)
                .await
                .is_err(),
            "the bake tries for the lock"
        );
        if freed_soon {
            drop(running_merge);
            trigger.await;
        } else {
            tokio::time::timeout(Duration::from_secs(10), trigger)
                .await
                .expect("the bake gives up");
            assert_eq!(pair.deletes_held(), held, "the bake did not run");
            assert!(table.bake_owed_now(), "the bake stays owed");
            drop(running_merge);
            pair.trigger().await;
        }
        assert!(pair.deletes_held() < held, "{name}: the bake prunes");
        pair.assert_rows().await;
    }
}

#[test]
fn a_bake_takes_snapshots_by_sequence_and_then_by_id() {
    let of = |ids: &[&str]| -> Vec<String> {
        let sequences = HashMap::from([("a", 9), ("b", 4), ("c", 7), ("d", 4), ("e", 7)]);
        let snapshots = ids.iter().map(|id| ((*id).to_string(), sequences[id]));
        crate::provider::table::bake_order(&snapshots.collect())
    };
    for ids in [["a", "b", "c", "d", "e"], ["e", "d", "c", "b", "a"]] {
        assert_eq!(of(&ids), ["b", "d", "c", "e", "a"]);
    }
}

/// While the writer's bake is paused after running out of memory (#18570), a trigger
/// waits for no staged update to settle, and no other instance gets the bake until the
/// pause ends. An update that ends meanwhile holds no later bake back.
#[tokio::test(flavor = "multi_thread")]
async fn a_paused_bake_settles_nothing_and_is_not_handed_out() {
    for (name, handed_out) in [
        ("paused_bake_then_handed_out", true),
        ("paused_bake_then_own", false),
    ] {
        let native = NativeCatalogConfig::default();
        let mut pair = Pair::with_inline_rows_merging_at(name, native, 1_000_000).await;
        pair.drain_writes_maintenance().await;
        let table = Arc::clone(&pair.writer.table);
        table.handed_out_merges.lock().last_asked = None;
        table
            .bake_backoff
            .record(&Err::<bool, ()>(()), std::time::Instant::now());
        table.bake_backoff.hold_pause();
        let held = pair.deletes_held();
        let update = pair.stage_inline_update().await;
        tokio::time::timeout(Duration::from_secs(2), pair.trigger())
            .await
            .expect("a paused bake waits for no update");
        assert_eq!(pair.deletes_held(), held, "the paused bake did not run");
        update.finish().await.expect("publish the update");
        assert_eq!(table.staged_key_deletes.oldest(), None);
        let held = pair.deletes_held();
        for over_ceiling in [true, false] {
            let ceiling = &table.compaction_lock.over_memory_ceiling;
            ceiling.store(over_ceiling, Ordering::Relaxed);
            let merge = table.hand_out_merge(None, true, true).await;
            assert!(merge.expect("answer").is_none(), "the bake is paused");
        }
        table.handed_out_merges.lock().last_asked = None;
        table.bake_backoff.end_pause();
        if handed_out {
            let bake = pair.hand_out().await;
            assert!(bake.bake);
            let merged = pair.merge(&bake).await;
            assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
        } else {
            pair.trigger().await;
        }
        assert!(pair.deletes_held() < held, "{name}: the bake prunes");
        pair.assert_rows().await;
    }
}

/// An update staged when a merge or bake is planned, and overtaken by a later write,
/// still replaces its rows in the result, whichever instance merges (#18647).
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_planned_beside_an_overtaken_update_leaves_its_deletes() {
    for (name, bake, handed_out, in_order) in [
        ("handed_out_merge_beside_staged", false, true, false),
        ("handed_out_bake_beside_staged", true, true, false),
        ("own_merge_beside_staged", false, false, false),
        ("own_merge_in_order", false, false, true),
    ] {
        let config = VortexConfig {
            compaction_background_interval_ms: 600_000,
            compaction_trigger_protected_snapshots: 5,
            bake_deletion_index_trigger: if bake { 100 } else { 1_000_000 },
            ..VortexConfig::default()
        };
        let mut pair = Pair::configured(name, 9, config).await;
        pair.drain_writes_maintenance().await;
        let mut overtaken = Some(pair.stage_update(100..200).await);
        if in_order {
            let update = overtaken.take().expect("staged");
            update.finish().await.expect("publish in order");
        }
        pair.upsert(300, 340, 3).await;
        let before = pair.live();
        if handed_out {
            let merge = pair.hand_out().await;
            assert_eq!(merge.bake, bake);
            let merged = pair.merge(&merge).await;
            assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
        } else {
            let table = &pair.writer.table;
            let merged = table.compact_protected_snapshots_subset(64).await;
            assert!(merged.expect("merge"), "the writer merges");
        }
        let merged_away = before.difference(&pair.live()).count();
        assert!(merged_away >= 5, "{name} merged {merged_away} snapshots");
        if let Some(overtaken) = overtaken {
            overtaken.finish().await.expect("publish it late");
        }
        pair.assert_rows().await;
    }
}

/// A bake leaves out the snapshots above a staged update's deletes. A pass takes them
/// once the update publishes, or fails, without another write or trigger (#18647).
#[tokio::test(flavor = "multi_thread")]
async fn a_bake_takes_what_a_staged_update_held_back_once_it_ends() {
    for (name, publishes) in [("held_back_published", true), ("held_back_failed", false)] {
        // No periodic compactor, whose tick would take them.
        let mut pair = Pair::with_a_bake_due(name, 0).await;
        pair.drain_writes_maintenance().await;
        let table = Arc::clone(&pair.writer.table);
        table.handed_out_merges.lock().last_asked = None;
        let before = pair.live();
        let without_the_update = pair.expected.clone();
        let staged = pair.stage_update(100..200).await;
        if !publishes {
            pair.expected = without_the_update;
        }
        for batch in 0..5 {
            pair.upsert(1000 + batch * 50, 1099 + batch * 50, 3).await;
        }
        let above: BTreeSet<String> = pair.live().difference(&before).cloned().collect();
        assert_eq!(above.len(), 5);
        assert!(
            table
                .bake_seq_prefix_protected_snapshots()
                .await
                .expect("bake"),
            "the bake takes the snapshots below the update"
        );
        assert!(pair.live().is_superset(&above), "it leaves those above");
        if publishes {
            staged.finish().await.expect("publish the update");
        } else {
            drop(staged);
        }
        tokio::time::timeout(Duration::from_secs(20), async {
            while pair.live().is_superset(&above) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("a later pass takes them");
        assert!(table.staged_key_deletes.oldest().is_none());
        pair.assert_rows().await;
    }
}

/// Short waits, so that a lost answer is given up on within a test.
fn gives_up_soon() -> NativeCatalogConfig {
    NativeCatalogConfig {
        retry_delay: Duration::from_millis(1),
        read_back_wait: Duration::from_millis(500),
        ..NativeCatalogConfig::default()
    }
}

/// A settle whose answer is lost may have removed the inline rows. Queries go on while
/// the store answers nothing. Whether it did or not, a flush or a bake after it and a
/// small write after that leave every row visible, and no deleted row comes back.
#[tokio::test(flavor = "multi_thread")]
async fn a_settle_of_unknown_outcome_hides_no_later_row() {
    for (name, lands, bake) in [
        ("settle_lost_landed_flush", true, false),
        ("settle_lost_flush", false, false),
        ("settle_lost_landed_bake", true, true),
        ("settle_lost_bake", false, true),
    ] {
        // No size-tier merge, which would take the snapshots before the bake.
        let pair = Pair::with_inline_rows_merging_at(name, gives_up_soon(), 1_000_000);
        let mut pair = pair.await;
        pair.key_delete(10_000..10_006).await;
        // A bake keeps the deletes of the newest snapshots.
        for batch in 9..15 {
            pair.upsert(batch * 50, batch * 50 + 99, batch).await;
        }
        pair.drain_writes_maintenance().await;
        // The read caches the view of the inline rows that the flush could take.
        pair.assert_rows().await;
        let table = Arc::clone(&pair.writer.table);
        let expected: Vec<(i64, i64)> = pair.expected.iter().map(|(id, v)| (*id, *v)).collect();
        pair.lose_answers(lands);
        let error = table.drop_hidden_inline_rows().await;
        let error = error.expect_err("no definite answer").to_string();
        assert!(error.contains("The outcome of this change"), "{error}");
        assert_eq!(pair.writer.rows(name).await, expected, "in the outage");
        pair.answer_again().await;
        let left = if lands { 0 } else { 6 };
        assert_eq!(pair.inline_rows().await, left, "{name}");

        if bake {
            table.handed_out_merges.lock().last_asked = None;
            let held = pair.deletes_held();
            pair.trigger().await;
            assert!(pair.deletes_held() < held, "{name}: the bake prunes");
            pair.assert_rows().await;
        }
        table.checkpoint_inlined_data().await.expect("flush");
        pair.upsert(20_000, 20_000, 9).await;
        assert_eq!(pair.inline_rows().await, 1, "the write is inline");
        pair.assert_rows().await;
    }
}

/// An update refused before it joins the record of its batch never commits, so its
/// deletes hold back no later bake.
#[tokio::test(flavor = "multi_thread")]
async fn an_update_its_record_refused_holds_back_no_bake() {
    let mut pair = Pair::with_inline_rows("handed_out_refused_update", gives_up_soon()).await;
    pair.key_delete(10_000..10_002).await;
    pair.drain_writes_maintenance().await;
    let before = pair.expected.clone();
    let update = pair.stage_update(300..400).await;
    pair.expected = before;
    let table = Arc::clone(&pair.writer.table);
    assert!(table.staged_key_deletes.oldest().is_some(), "staged");
    pair.lose_answers(true);
    // The dataset takes no change until this one's outcome is known.
    pair.writer
        .table
        .drop_hidden_inline_rows()
        .await
        .expect_err("no definite answer");
    let (refused, scope) = crate::catalog::with_same_record_commits(update.finish()).await;
    let refused = refused.expect_err("the record takes no change").to_string();
    drop(scope);
    pair.answer_again().await;
    pair.assert_rows().await;
    assert_eq!(table.staged_key_deletes.oldest(), None, "{refused}");
}

/// The record that settles the inline rows for a returned bake can land with its
/// answer lost. The bake is then not committed, its return is not refused, and its
/// files are kept for another return.
#[tokio::test(flavor = "multi_thread")]
async fn a_bake_whose_settle_has_an_unknown_outcome_commits_when_sent_again() {
    let mut pair = Pair::with_inline_rows("handed_out_bake_settle_lost", gives_up_soon()).await;
    pair.key_delete(10_000..10_002).await;
    let bake = pair.hand_out().await;
    assert!(bake.bake);
    let bake = pair.merge(&bake).await;
    pair.drain_writes_maintenance().await;
    pair.lose_answers(true);
    let table = Arc::clone(&pair.writer.table);
    let error = table
        .commit_handed_out_merge(&bake)
        .await
        .expect_err("no definite answer");
    assert!(
        error.to_string().contains("whose outcome is unknown"),
        "{error}"
    );
    assert!(!pair.live().contains(&bake.id));
    // The bake is the writer's now. Keep it from running it before the second return.
    let no_bake = Arc::new(tokio::sync::Semaphore::new(0));
    *table.compaction_lock.bake_slot_override.lock() = Some(no_bake);
    let no_merge = table.hold_compaction().await;
    pair.answer_again().await;
    assert_eq!(pair.inline_rows().await, 4, "the record landed");
    pair.assert_rows().await;
    let data = table.data_files_prefix(&bake.id);
    let data = data.expect("a data prefix").expect("in a store");
    for file in &bake.outputs {
        let file = crate::object_child(&data, &file.name);
        pair.bucket.head(&file).await.expect("the merged file");
    }
    drop(no_merge);
    assert_eq!(pair.commit(&bake).await, MergeCommitOutcome::Committed);
    pair.assert_rows().await;
    pair.upsert(10_000, 10_003, 9).await;
    pair.assert_rows().await;
}

/// The writer leaves a due bake while an instance runs it, and runs it itself
/// once it did not come back in time. A late return then changes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn the_writer_bakes_what_was_not_returned_in_time() {
    let pair = Pair::with_a_bake_due("handed_out_bake_expires", 600_000).await;
    let table = &pair.writer.table;
    pair.drain_writes_maintenance().await;
    let trigger = || async {
        super::super::super::compaction::CompactionRunner::run_compaction_trigger(table.as_ref())
            .await
            .expect("a pass")
    };
    let merge = pair.hand_out().await;
    let merged = pair.merge(&merge).await;
    let held = pair.deletes_held();
    // Due for long: only the running bake keeps the writer from its own.
    table.handed_out_merges.lock().bake_due_since = Instant::now().checked_sub(LONGEST_CLAIM);
    trigger().await;
    assert_eq!(pair.outcomes(CompactionKind::Bake), []);
    assert_eq!(pair.deletes_held(), held);
    for assigned in table.handed_out_merges.lock().assigned.values_mut() {
        assigned.expires_at = Instant::now();
    }
    trigger().await;
    assert!(pair.deletes_held() < held, "the writer baked and pruned");
    let live = pair.live();
    assert!(
        merge
            .inputs
            .iter()
            .all(|input| !live.contains(&input.snapshot_id))
    );
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Overtaken);
    pair.assert_rows().await;
    assert_eq!(
        pair.outcomes(CompactionKind::Bake),
        [CompactionOutcome::Expired, CompactionOutcome::Committed]
    );
}

/// With too few snapshots for a merge, no timer and no write, the writer still
/// runs a bake that an instance took and did not return.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_without_a_timer_takes_a_lost_bake_back() {
    let config = VortexConfig {
        compaction_background_interval_ms: 0,
        bake_deletion_index_trigger: 100,
        ..VortexConfig::default()
    };
    let pair = Pair::configured("handed_out_bake_no_timer", 6, config).await;
    let table = &pair.writer.table;
    assert!(table.bake_owed_now());
    pair.drain_writes_maintenance().await;
    assert!(!table.post_write_compaction_due(), "no merge is due");
    let merge = pair.hand_out().await;
    assert!(merge.bake);
    let soon = Instant::now() + Duration::from_millis(500);
    for assigned in table.handed_out_merges.lock().assigned.values_mut() {
        assigned.expires_at = soon;
    }
    let slot = Arc::new(tokio::sync::Semaphore::new(0));
    *table.compaction_lock.bake_slot_override.lock() = Some(Arc::clone(&slot));
    table.wake_for_handed_out_merges(soon);
    let next = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let next = table.handed_out_merges.lock().wakes_at;
            let skipped = table.bake_slot_skips.load(Ordering::Relaxed) > 0;
            if let Some(next) = next.filter(|next| skipped && *next > soon) {
                break next;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("another dataset's bake is in the way, so the writer tries again");
    assert!(next <= Instant::now() + SHORTEST_INTERVAL);
    slot.add_permits(1);
    table.wake_for_handed_out_merges(Instant::now());
    pair.assert_leaves(&merge).await;
    pair.assert_rows().await;
}

/// The commit of a returned bake waits for a merge that runs beside it: one that
/// committed between the bake's check and its prune would escape the check.
#[tokio::test(flavor = "multi_thread")]
async fn a_returned_bake_commits_alone() {
    let pair = Pair::with_a_bake_due("handed_out_bake_alone", 600_000).await;
    pair.drain_writes_maintenance().await;
    {
        let _writers_own = pair.writer.table.compaction_lock.lock.write().await;
        assert!(
            !matches!(
                pair.writer.table.choose_bake(None, true).await,
                BakeChoice::Due(_)
            ),
            "the writer runs a bake of its own"
        );
    }
    let merge = pair.hand_out().await;
    let merged = pair.merge(&merge).await;
    let table = &pair.writer.table;
    let beside = table.compaction_lock.lock.read().await;
    let commit = tokio::spawn({
        let (table, merged) = (Arc::clone(table), merged.clone());
        async move { table.commit_handed_out_merge(&merged).await }
    });
    // A queued exclusive wait refuses every later hold.
    tokio::time::timeout(Duration::from_secs(30), async {
        while table.compaction_lock.lock.try_read().is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the commit waits for the lock alone");
    assert!(!pair.live().contains(&merged.id));
    drop(beside);
    let outcome = commit.await.expect("join").expect("a definite outcome");
    assert_eq!(outcome, MergeCommitOutcome::Committed);
    pair.assert_rows().await;
}

/// An instance runs one bake at a time, its own and other writers' alike.
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_waits_for_its_bake_slot() {
    let pair = Pair::with_a_bake_due("handed_out_bake_slot", 600_000).await;
    let slot = Arc::new(tokio::sync::Semaphore::new(0));
    *pair.replica.table.compaction_lock.bake_slot_override.lock() = Some(Arc::clone(&slot));
    let merge = pair.hand_out().await;
    let run = pair.replica.table.run_handed_out_merge(merge.clone());
    tokio::pin!(run);
    assert!(
        tokio::time::timeout(Duration::from_millis(300), &mut run)
            .await
            .is_err(),
        "another bake holds the slot"
    );
    slot.add_permits(1);
    let merged = run.await.expect("bake").expect("the inputs are live");
    assert_eq!(slot.available_permits(), 1);
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    pair.assert_rows().await;
}

/// A bake takes no snapshot that another instance is merging.
#[tokio::test(flavor = "multi_thread")]
async fn a_bake_ends_before_a_snapshot_another_merge_holds() {
    let pair = Pair::with_a_bake_due("handed_out_bake_claimed", 600_000).await;
    let ids: Vec<String> = pair.live().into_iter().collect();
    let table = &pair.writer.table;
    let claim = |id: &String| {
        ProtectedMergeClaimGuard::try_claim(
            &table.protected_merge_claims,
            vec![id.clone()],
            Some(0),
            0,
            None,
            |_| true,
        )
        .expect("claim")
    };
    let held = claim(&ids[3]);
    let merge = pair.hand_out().await;
    let inputs: Vec<&String> = merge
        .inputs
        .iter()
        .map(|input| &input.snapshot_id)
        .collect();
    assert!(merge.bake);
    assert_eq!(inputs, ids[..3].iter().collect::<Vec<_>>());
    drop(held);
    let merged = pair.merge(&merge).await;
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    pair.assert_rows().await;
}

/// A seeded generator, `splitmix64`.
struct SplitMix(u64);

impl SplitMix {
    /// A number from `from` up to, and without, `to`.
    fn range(&mut self, from: i64, to: i64) -> i64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        from + i64::try_from((mixed ^ (mixed >> 31)) % to.abs_diff(from)).expect("in range")
    }
}

/// Random upserts and deletes before and during each merge a replica runs, bakes
/// and size-tier merges alike: every instance serves what a map of the writes holds.
#[tokio::test(flavor = "multi_thread")]
async fn random_writes_beside_replica_bakes_keep_every_row() {
    let seed: u64 = std::env::var("BAKE_SEED")
        .ok()
        .and_then(|seed| seed.parse().ok())
        .unwrap_or(0x16250);
    println!("BAKE_SEED={seed}");
    for (name, inline_max_rows) in [
        ("handed_out_bake_random", 0),
        ("handed_out_bake_random_inline", 40),
    ] {
        random_writes_beside_replica_bakes(name, inline_max_rows, seed).await;
    }
}

async fn random_writes_beside_replica_bakes(name: &'static str, inline_max_rows: usize, seed: u64) {
    let mut rng = SplitMix(seed);
    let config = VortexConfig {
        compaction_background_interval_ms: 600_000,
        compaction_trigger_protected_snapshots: 5,
        bake_deletion_index_trigger: 60,
        inline_max_rows,
        inline_max_bytes: 1 << 20,
        ..VortexConfig::default()
    };
    let mut pair = Pair::laid_out(name, 2, config).await;
    let (mut bakes, mut others) = (0, 0);
    // Some seeds need more rounds to reach both kinds of merge.
    for round in 0..60 {
        if round >= 12 && bakes > 0 && others > 0 {
            break;
        }
        for step in 0..rng.range(1, 4) {
            random_write(&mut pair, &mut rng, round * 10 + step).await;
        }
        let Some(merge) = pair
            .writer
            .table
            .hand_out_merge(None, true, true)
            .await
            .expect("hand out")
        else {
            continue;
        };
        let merged = pair.merge(&merge).await;
        for step in 4..4 + rng.range(0, 3) {
            random_write(&mut pair, &mut rng, round * 10 + step).await;
        }
        assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
        if merge.bake {
            bakes += 1;
        } else {
            others += 1;
        }
        pair.assert_rows().await;
    }
    println!("{name}: {bakes} bakes, {others} other merges");
    assert!(bakes > 0 && others > 0);
}

async fn random_write(pair: &mut Pair, rng: &mut SplitMix, v: i64) {
    let first = rng.range(0, 400);
    let last = first + rng.range(0, 80);
    if rng.range(0, 4) > 0 {
        pair.upsert(first, last, v).await;
    } else {
        pair.delete(first, last).await;
    }
}

/// A prune can drop the delete that an input was exempt from before the merge
/// comes back. It is still in storage, where it would hide the merged rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_pruned_delete_an_input_was_exempt_from_overtakes_the_merge() {
    let pair = Pair::with_batches("handed_out_exempt_pruned", 9).await;
    let merge = pair.hand_out().await;
    let mut merged = pair.merge(&merge).await;
    let table = &pair.writer.table;
    let oldest = merge.inputs.iter().map(|input| input.threshold).min();
    let oldest = oldest.expect("inputs");
    merged.cutoff = oldest;
    for assigned in table.handed_out_merges.lock().assigned.values_mut() {
        assigned.cutoff = oldest;
    }
    table.prune_deletion_index_at_or_below(i64::MAX);
    let outcome = pair.commit(&merged).await;
    let ctx = SessionContext::new();
    let catalog = open_catalog(&pair.bucket, Access::Replica).await;
    let opened = builder(&pair.bucket, &pair.data_url, &catalog, &ctx)
        .open(pair.name)
        .await
        .expect("open the location again");
    let opened = Instance::new(pair.name, ctx, opened);
    let expected: Vec<(i64, i64)> = pair.expected.iter().map(|(id, v)| (*id, *v)).collect();
    assert_eq!(opened.rows(pair.name).await, expected, "a new instance");
    assert_eq!(outcome, MergeCommitOutcome::Overtaken);
}

/// A merge handed out while a bake prunes takes its cutoff from the pruned index
/// or the floor, so the floor rises first. A cutoff below a pruned delete, whose
/// vector is still in storage, would hide the rows of a key written again since.
#[tokio::test(flavor = "multi_thread")]
async fn the_floor_of_later_cutoffs_rises_before_a_bake_prunes() {
    let config = VortexConfig {
        compaction_background_interval_ms: 600_000,
        compaction_trigger_protected_snapshots: 4,
        bake_deletion_index_trigger: 100,
        ..VortexConfig::default()
    };
    let mut pair = Pair::configured("handed_out_bake_floor", 6, config).await;
    // New keys record no delete, so the bake applies every one there is.
    for batch in 0..4 {
        let first = 10_000 + batch * 100;
        pair.upsert(first, first + 99, 50).await;
    }
    let table = Arc::clone(&pair.writer.table);
    let newest = table.deletion_index_max_sequence().expect("deletes");
    let merge = pair.hand_out().await;
    assert!(merge.bake);
    let merged = pair.merge(&merge).await;
    let floor = Arc::new(AtomicI64::new(-1));
    *table.test_pre_bake_prune_publish_hook.lock() = Some(Box::new({
        let (table, floor) = (Arc::clone(&table), Arc::clone(&floor));
        move || {
            Box::pin(async move {
                let raised = table.pruned_delete_sequence.load(Ordering::SeqCst);
                floor.store(raised, Ordering::SeqCst);
            })
        }
    }));
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    assert_eq!(pair.deletes_held(), 0);
    assert_eq!(floor.load(Ordering::SeqCst), newest);
    for batch in 4..6 {
        let first = 10_000 + batch * 100;
        pair.upsert(first, first + 99, 50).await;
    }
    let merge = pair.hand_out().await;
    assert_eq!(merge.cutoff, newest);
    let merged = pair.merge(&merge).await;
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    pair.assert_rows().await;
}

/// A lost bake is the writer's to run at its next pass, and goes out again when
/// that pass puts it off for the writes.
#[tokio::test(flavor = "multi_thread")]
async fn a_bake_the_writer_put_off_goes_out_again() {
    let pair = Pair::with_a_bake_due("handed_out_bake_again", 600_000).await;
    let table = &pair.writer.table;
    pair.drain_writes_maintenance().await;
    let lost = pair.lose_a_bake().await;
    assert!(
        table
            .hand_out_merge(None, true, true)
            .await
            .expect("answer")
            .is_none(),
        "no merge of the snapshots the writer is to bake"
    );
    for _ in 0..crate::provider::tuning::WARMUP_BATCHES * 3 {
        let apply = Duration::from_millis(200);
        table.context.record_ingest(100, 0, 10_000, apply, None);
    }
    pair.trigger().await;
    assert_eq!(
        pair.outcomes(CompactionKind::Bake),
        [CompactionOutcome::Expired]
    );
    assert!(table.leaves_bake_to_other_instances());
    let merge = pair.hand_out().await;
    assert!(merge.bake);
    assert_eq!(merge.inputs, lost.inputs);
    let merged = pair.merge(&merge).await;
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    pair.assert_rows().await;
}

/// The writer's turn lasts while another dataset bakes, and ends with the bake.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_bake_stays_the_writers_until_it_bakes() {
    let config = VortexConfig {
        compaction_background_interval_ms: 600_000,
        bake_deletion_index_trigger: 100,
        ..VortexConfig::default()
    };
    let pair = Pair::configured("handed_out_bake_turn", 6, config).await;
    let table = &pair.writer.table;
    pair.drain_writes_maintenance().await;
    assert!(!table.post_write_compaction_due(), "no merge is due");
    let slot = Arc::new(tokio::sync::Semaphore::new(0));
    *table.compaction_lock.bake_slot_override.lock() = Some(Arc::clone(&slot));
    let held = pair.deletes_held();
    pair.lose_a_bake().await;
    for _ in 0..2 {
        pair.trigger().await;
        assert_eq!(pair.deletes_held(), held, "another dataset bakes");
        assert!(!matches!(
            table.choose_bake(None, true).await,
            BakeChoice::Due(_)
        ));
        assert!(!table.leaves_bake_to_other_instances());
    }
    slot.add_permits(1);
    pair.trigger().await;
    assert!(pair.deletes_held() < held, "the writer baked and pruned");
    assert!(table.handed_out_merges.lock().writers.bake.is_empty());
    pair.assert_rows().await;
}

/// While another dataset bakes, the writer merges the snapshots of a lost bake
/// that a merge is due for, and the bake then goes out again.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_merges_beside_a_lost_bake() {
    let pair = Pair::with_a_bake_due("handed_out_bake_beside", 600_000).await;
    let table = &pair.writer.table;
    pair.drain_writes_maintenance().await;
    let slot = Arc::new(tokio::sync::Semaphore::new(0));
    *table.compaction_lock.bake_slot_override.lock() = Some(Arc::clone(&slot));
    let held = pair.deletes_held();
    let lost = pair.lose_a_bake().await;
    pair.trigger().await;
    let live = pair.live();
    assert!(
        lost.inputs
            .iter()
            .any(|input| !live.contains(&input.snapshot_id)),
        "the writer merged"
    );
    assert_eq!(pair.deletes_held(), held, "no bake ran");
    assert!(table.bake_owed_now());
    assert!(table.leaves_bake_to_other_instances());
    pair.assert_rows().await;
}

/// A late return that commits leaves the writer no turn at the next bake.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_bake_ends_the_writers_turn() {
    let pair = Pair::with_a_bake_due("handed_out_bake_late", 600_000).await;
    let table = &pair.writer.table;
    pair.drain_writes_maintenance().await;
    let merge = pair.hand_out().await;
    let merged = pair.merge(&merge).await;
    pair.expire_all();
    assert!(!table.handed_out_merges.lock().writers.bake.is_empty());
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    table.expire_handed_out_merges();
    assert!(table.handed_out_merges.lock().writers.bake.is_empty());
    pair.assert_rows().await;
}

/// A bake handed out while the writer waited for its bake slot is not run twice.
#[tokio::test(flavor = "multi_thread")]
async fn the_writer_runs_no_bake_another_instance_took() {
    let pair = Pair::with_a_bake_due("handed_out_bake_taken", 600_000).await;
    let table = &pair.writer.table;
    pair.drain_writes_maintenance().await;
    let slot = Arc::new(tokio::sync::Semaphore::new(0));
    *table.compaction_lock.bake_slot_override.lock() = Some(Arc::clone(&slot));
    let bake = table.bake_seq_prefix_protected_snapshots();
    tokio::pin!(bake);
    assert!(
        tokio::time::timeout(Duration::from_millis(300), &mut bake)
            .await
            .is_err(),
        "another bake holds the slot"
    );
    let merge = pair.hand_out().await;
    assert!(merge.bake);
    slot.add_permits(1);
    assert!(!bake.await.expect("the writer's pass"));
    let merged = pair.merge(&merge).await;
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    pair.assert_rows().await;
}

/// A bake that every instance loses keeps no more records than the last ones.
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_lost_long_ago_is_forgotten() {
    let pair = Pair::with_a_bake_due("handed_out_bake_forgotten", 600_000).await;
    let table = &pair.writer.table;
    pair.drain_writes_maintenance().await;
    pair.lose_a_bake().await;
    assert_eq!(table.handed_out_merges.lock().assigned.len(), 1);
    for assigned in table.handed_out_merges.lock().assigned.values_mut() {
        assigned.expires_at = Instant::now()
            .checked_sub(LONGEST_CLAIM)
            .expect("the machine is up for longer");
    }
    table.expire_handed_out_merges();
    assert!(table.handed_out_merges.lock().assigned.is_empty());
}

/// An instance busy with other merges gives up a merge the writer takes back.
#[tokio::test]
async fn a_replica_does_not_wait_for_long_to_start() {
    let hour = Duration::from_hours(1).as_secs() * 1000;
    for (name, interval_ms, waits) in [
        ("handed_out_no_permit", 0, SHORTEST_INTERVAL),
        ("handed_out_no_permit_hour", hour, LONGEST_CLAIM / 2),
    ] {
        let pair = Pair::with_a_bake_due(name, interval_ms).await;
        let merge = pair.hand_out().await;
        let budget = crate::provider::compaction_budget();
        let permits = u32::try_from(budget.available_permits()).expect("few permits");
        let busy = budget.acquire_many_owned(permits).await.expect("permits");
        tokio::time::pause();
        let started = Instant::now();
        let run = pair.replica.table.run_handed_out_merge(merge.clone());
        assert!(run.await.expect("no error").is_none());
        assert_eq!(started.elapsed().as_secs(), waits.as_secs(), "{name}");
        drop(busy);
        assert!(crate::provider::compaction_budget().available_permits() > 0);
        let slot = Arc::new(tokio::sync::Semaphore::new(0));
        *pair.replica.table.compaction_lock.bake_slot_override.lock() = Some(slot);
        let started = Instant::now();
        let merged = pair.replica.table.run_handed_out_merge(merge).await;
        assert!(merged.expect("no error").is_none());
        assert_eq!(started.elapsed().as_secs(), waits.as_secs(), "{name} slot");
        tokio::time::resume();
    }
}

/// Without a timer, a due bake that is turned away is tried again, whether a
/// return was refused after its wake passed or no instance took the bake.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_without_a_timer_tries_a_bake_again() {
    for (name, taken) in [
        ("handed_out_bake_refused", true),
        ("handed_out_bake_untaken", false),
    ] {
        let config = VortexConfig {
            compaction_background_interval_ms: 0,
            bake_deletion_index_trigger: 100,
            ..VortexConfig::default()
        };
        let pair = Pair::configured(name, 6, config).await;
        let table = &pair.writer.table;
        pair.drain_writes_maintenance().await;
        let slot = Arc::new(tokio::sync::Semaphore::new(0));
        *table.compaction_lock.bake_slot_override.lock() = Some(Arc::clone(&slot));
        if taken {
            let merge = pair.hand_out().await;
            let mut merged = pair.merge(&merge).await;
            merged.cutoff += 1;
            table.handed_out_merges.lock().wakes_at = None;
            refused(&pair.commit(&merged).await);
        } else {
            {
                let mut handed_out = table.handed_out_merges.lock();
                handed_out.last_asked = Some(Instant::now());
                handed_out.bake_due_since = Instant::now().checked_sub(LONGEST_CLAIM);
            }
            pair.trigger().await;
        }
        tokio::time::timeout(Duration::from_secs(20), async {
            while table.bake_slot_skips.load(Ordering::Relaxed) == 0
                || table.handed_out_merges.lock().wakes_at.is_none()
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("another dataset's bake is in the way, so the writer tries again");
        let held = pair.deletes_held();
        slot.add_permits(1);
        table.wake_for_handed_out_merges(Instant::now());
        tokio::time::timeout(Duration::from_secs(20), async {
            while pair.deletes_held() == held {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the writer bakes");
        pair.assert_rows().await;
    }
}

/// Without a timer, a bake that a storage fault ended is tried again.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_without_a_timer_tries_a_failed_bake_again() {
    let config = VortexConfig {
        compaction_background_interval_ms: 0,
        bake_deletion_index_trigger: 100,
        ..VortexConfig::default()
    };
    let pair = Pair::configured("handed_out_bake_fault", 6, config).await;
    let table = &pair.writer.table;
    pair.drain_writes_maintenance().await;
    pair.lose_a_bake().await;
    table.handed_out_merges.lock().wakes_at = None;
    let is_data = |path: &Path| path.as_ref().ends_with(".vortex");
    for op in [Op::Get, Op::Put, Op::Create] {
        pair.faults.fail_while(op, is_data);
    }
    let held = pair.deletes_held();
    let pass =
        super::super::super::compaction::CompactionRunner::run_compaction_trigger(table.as_ref())
            .await;
    assert!(pass.is_err(), "{pass:?}");
    assert_eq!(pair.deletes_held(), held);
    assert!(table.handed_out_merges.lock().wakes_at.is_some());
    pair.faults.clear_rules();
    // The writer had its turn, so the bake is offered again for an interval.
    assert!(table.leaves_bake_to_other_instances());
    table.handed_out_merges.lock().bake_due_since = Instant::now().checked_sub(SHORTEST_INTERVAL);
    table.wake_for_handed_out_merges(Instant::now());
    tokio::time::timeout(Duration::from_secs(20), async {
        while pair.deletes_held() == held {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the writer bakes");
    pair.assert_rows().await;
}

/// A plan made before a bake was lost does not take it from the writer.
#[tokio::test(flavor = "multi_thread")]
async fn a_bake_chosen_before_another_was_lost_is_not_handed_out() {
    let pair = Pair::with_a_bake_due("handed_out_bake_stale_plan", 600_000).await;
    let table = &pair.writer.table;
    pair.drain_writes_maintenance().await;
    let BakeChoice::Due(chosen) = table.choose_bake(None, true).await else {
        panic!("a bake is due");
    };
    drop(table.claim_chosen(&chosen).expect("no merge holds them"));
    let ran_out_of_memory = Err::<bool, ()>(());
    table
        .bake_backoff
        .record(&ran_out_of_memory, Instant::now().into());
    table.bake_backoff.hold_pause();
    assert!(table.claim_chosen(&chosen).is_none(), "the bake is paused");
    table.bake_backoff.end_pause();
    pair.lose_a_bake().await;
    assert!(table.claim_chosen(&chosen).is_none());
    assert!(table.protected_merge_claims.lock().is_empty());
}

/// The writer waits for no bake whose snapshots left, and says so when it returns.
#[tokio::test(flavor = "multi_thread")]
async fn a_bake_whose_snapshots_left_is_not_waited_for() {
    let mut pair = Pair::with_a_bake_due("handed_out_bake_left", 600_000).await;
    let table = Arc::clone(&pair.writer.table);
    pair.drain_writes_maintenance().await;
    let merge = pair.hand_out().await;
    let merged = pair.merge(&merge).await;
    pair.writer
        .run(&format!(
            "INSERT OVERWRITE {} SELECT value AS id, 7 AS v FROM generate_series(1, 5)",
            pair.name
        ))
        .await;
    pair.expected = (1..=5).map(|id| (id, 7)).collect();
    table.expire_handed_out_merges();
    assert!(!table.handed_out_merges.lock().holds_bake());
    assert_eq!(table.protected_merge_claims.lock().view().len(), 0);
    assert!(table.protected_merge_claims.lock().is_empty());
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Overtaken);
    pair.assert_rows().await;
    assert_eq!(
        pair.outcomes(CompactionKind::Bake),
        [CompactionOutcome::AbortedConcurrentChange]
    );
}

/// Over its memory ceiling the writer bakes at once, whoever else is baking.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_over_its_memory_ceiling_bakes_what_it_handed_out() {
    let pair = Pair::with_a_bake_due("handed_out_bake_ceiling", 600_000).await;
    let table = &pair.writer.table;
    pair.drain_writes_maintenance().await;
    let merge = pair.hand_out().await;
    let merged = pair.merge(&merge).await;
    let held = pair.deletes_held();
    pair.trigger().await;
    assert_eq!(pair.deletes_held(), held, "left to the other instance");
    table
        .compaction_lock
        .over_memory_ceiling
        .store(true, Ordering::Relaxed);
    pair.trigger().await;
    assert!(pair.deletes_held() < held, "the writer baked and pruned");
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Overtaken);
    pair.assert_rows().await;
}

/// Merges of one size and a bake are out at once, run at once and commit in any
/// order, while the writer keeps writing.
#[tokio::test(flavor = "multi_thread")]
async fn merges_and_a_bake_run_side_by_side() {
    let config = VortexConfig {
        compaction_background_interval_ms: 600_000,
        compaction_trigger_protected_snapshots: 5,
        bake_deletion_index_trigger: 100,
        ..VortexConfig::default()
    };
    let mut pair = Pair::configured("handed_out_side_by_side", 9, config).await;
    let mut merges = vec![pair.hand_out().await];
    for next in 1..3 {
        for batch in 0..6 {
            // Other keys, so that the deletes the bake applies stay the newest.
            let first = 1000 + batch * 50;
            pair.upsert(first, first + 99, next * 10 + batch).await;
        }
        merges.push(pair.hand_out().await);
    }
    assert_eq!(
        merges.iter().map(|merge| merge.bake).collect::<Vec<_>>(),
        [true, false, false]
    );
    let inputs: Vec<&String> = merges
        .iter()
        .flat_map(|merge| merge.inputs.iter().map(|input| &input.snapshot_id))
        .collect();
    assert_eq!(inputs.iter().collect::<BTreeSet<_>>().len(), inputs.len());
    let (bake, first, second) = tokio::join!(
        pair.merge(&merges[0]),
        pair.merge(&merges[1]),
        pair.merge(&merges[2])
    );
    pair.upsert(1120, 1180, 99).await;
    pair.delete(1010, 1030).await;
    let held = pair.deletes_held();
    let outcomes = tokio::join!(
        pair.commit(&second),
        pair.commit(&bake),
        pair.commit(&first)
    );
    assert_eq!(
        <[MergeCommitOutcome; 3]>::from(outcomes),
        [const { MergeCommitOutcome::Committed }; 3]
    );
    assert!(pair.deletes_held() < held, "the writer pruned");
    pair.assert_rows().await;
}

/// Random writes while several merges are out at once, and come back in any
/// order: every instance serves what a map of the writes holds.
#[tokio::test(flavor = "multi_thread")]
async fn random_writes_beside_several_merges_keep_every_row() {
    let seed: u64 = std::env::var("BAKE_SEED")
        .ok()
        .and_then(|seed| seed.parse().ok())
        .unwrap_or(0x16250);
    println!("BAKE_SEED={seed}");
    let mut rng = SplitMix(seed);
    let config = VortexConfig {
        compaction_background_interval_ms: 600_000,
        compaction_trigger_protected_snapshots: 5,
        bake_deletion_index_trigger: 60,
        ..VortexConfig::default()
    };
    let mut pair = Pair::configured("handed_out_several_random", 2, config).await;
    let mut returned: Vec<(bool, MergedSnapshot)> = Vec::new();
    let (mut bakes, mut others, mut most_out) = (0, 0, 0);
    for round in 0..80 {
        for step in 0..rng.range(1, 5) {
            random_write(&mut pair, &mut rng, round * 10 + step).await;
        }
        let first = pair
            .writer
            .table
            .hand_out_merge(None, true, true)
            .await
            .expect("hand out");
        let second = pair
            .writer
            .table
            .hand_out_merge(None, true, true)
            .await
            .expect("hand out");
        let run = async |merge: Option<HandedOutMerge>| {
            let merge = merge?;
            let merged = pair.replica.table.run_handed_out_merge(merge.clone()).await;
            // `None` once another change took an input.
            Some((merge.bake, merged.expect("merge on the replica")?))
        };
        let (first, second) = tokio::join!(run(first), run(second));
        returned.extend(first.into_iter().chain(second));
        most_out = most_out.max(returned.len());
        let last = round >= 23 && bakes > 0 && others > 0 && most_out > 1;
        let keeps = if last { 0 } else { 2 };
        while returned.len() > keeps || (!returned.is_empty() && rng.range(0, 2) == 0) {
            let at = rng.range(0, i64::try_from(returned.len()).expect("a few"));
            let (bake, merged) = returned.swap_remove(usize::try_from(at).expect("in range"));
            match pair.commit(&merged).await {
                MergeCommitOutcome::Committed if bake => bakes += 1,
                MergeCommitOutcome::Committed => others += 1,
                outcome => assert_eq!(outcome, MergeCommitOutcome::Overtaken),
            }
            pair.assert_rows().await;
        }
        if last {
            break;
        }
    }
    println!("{bakes} bakes, {others} other merges, {most_out} out at once");
    assert!(bakes > 0 && others > 0 && most_out > 1);
}

/// Instances that ask at the same time are each given a merge that fits them.
#[tokio::test(flavor = "multi_thread")]
async fn asks_at_the_same_time_each_get_a_merge_that_fits() {
    let config = VortexConfig {
        compaction_background_interval_ms: 600_000,
        // The third ask is left with the last five.
        compaction_trigger_protected_snapshots: 5,
        ..VortexConfig::default()
    };
    let pair = Pair::configured("handed_out_together", 15, config).await;
    let table = &pair.writer.table;
    let all = pair.hand_out().await;
    let each = all.input_bytes() / 3 + 1;
    pair.expire_all();
    *table.handed_out_merges.lock() = HandedOutMerges::default();
    let ask = || table.hand_out_merge(Some(each), true, true);
    let (first, second, third) = tokio::join!(ask(), ask(), ask());
    let given: Vec<HandedOutMerge> = [first, second, third]
        .into_iter()
        .map(|merge| merge.expect("hand out").expect("a merge for each"))
        .collect();
    assert!(given.iter().all(|merge| merge.input_bytes() <= each));
    let inputs: Vec<&String> = given
        .iter()
        .flat_map(|merge| merge.inputs.iter().map(|input| &input.snapshot_id))
        .collect();
    assert_eq!(inputs.iter().collect::<BTreeSet<_>>().len(), inputs.len());
    for merge in &given {
        let merged = pair.merge(merge).await;
        assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    }
    pair.assert_rows().await;
}

/// An ask whose merge another ask took while it planned is given the next one.
#[tokio::test(flavor = "multi_thread")]
async fn an_ask_that_lost_its_merge_plans_again() {
    let config = VortexConfig {
        compaction_background_interval_ms: 600_000,
        compaction_trigger_protected_snapshots: 5,
        ..VortexConfig::default()
    };
    let pair = Pair::configured("handed_out_collision", 15, config).await;
    let table = Arc::clone(&pair.writer.table);
    let all = table.choose_subset_merge(None, &HashSet::new()).await;
    let each = all.expect("a merge is due").bytes / 3 + 1;
    let other: Arc<parking_lot::Mutex<Option<HandedOutMerge>>> = Arc::default();
    let asked = Arc::new(AtomicUsize::new(0));
    *table.test_mem_tier_step_hook.lock() = Some(Arc::new({
        let (table, other) = (Arc::clone(&table), Arc::clone(&other));
        move |step| {
            let (table, other) = (Arc::clone(&table), Arc::clone(&other));
            let first = step == "ProtectedMergeSizing" && asked.fetch_add(1, Ordering::SeqCst) == 0;
            Box::pin(async move {
                if first {
                    let merge = Box::pin(table.hand_out_merge(Some(each), true, true)).await;
                    *other.lock() = merge.expect("hand out");
                }
            })
        }
    }));
    let merge = table.hand_out_merge(Some(each), true, true).await;
    *table.test_mem_tier_step_hook.lock() = None;
    let merge = merge.expect("hand out").expect("the next merge");
    let other = other.lock().take().expect("the other ask was given one");
    let ids = |merge: &HandedOutMerge| -> HashSet<String> {
        let inputs = merge.inputs.iter();
        inputs.map(|input| input.snapshot_id.clone()).collect()
    };
    for given in [&merge, &other] {
        assert!(given.inputs.len() >= 2 && given.input_bytes() <= each);
    }
    assert!(ids(&merge).is_disjoint(&ids(&other)));
}

/// A bake that becomes due while a merge holds the oldest snapshots goes out next,
/// before the merges that would take them.
#[tokio::test(flavor = "multi_thread")]
async fn a_due_bake_goes_out_before_later_merges() {
    let config = VortexConfig {
        compaction_background_interval_ms: 600_000,
        compaction_trigger_protected_snapshots: 5,
        bake_deletion_index_trigger: 400,
        ..VortexConfig::default()
    };
    let mut pair = Pair::configured("handed_out_bake_first", 6, config).await;
    let table = Arc::clone(&pair.writer.table);
    let merge = pair.hand_out().await;
    assert!(!merge.bake);
    for batch in 0..8 {
        pair.upsert(batch * 50, batch * 50 + 99, 100 + batch).await;
    }
    assert!(table.bake_owed_now());
    let ask = async |max_bytes, can_bake| {
        let merge = table.hand_out_merge(max_bytes, can_bake, true).await;
        merge.expect("hand out")
    };
    for can_bake in [true, false] {
        let held = ask(None, can_bake).await;
        assert!(held.is_none(), "the bake waits for the merge that is out");
    }
    let merged = pair.merge(&merge).await;
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    // Without a bake that needs them, five of the snapshots would go out.
    let none = HashSet::new();
    let subset = table.choose_subset_merge(None, &none).await;
    assert!(subset.expect("a merge is due").inputs.len() >= 5);
    assert!(ask(None, false).await.is_none());
    assert!(ask(Some(1), true).await.is_none());
    let without_room = table.choose_bake(Some(1), true).await;
    assert!(matches!(without_room, BakeChoice::Reserved(_)));
    let bake = pair.hand_out().await;
    assert!(bake.bake);
    let long_ago = Instant::now().checked_sub(LONGEST_CLAIM);
    assert!(long_ago.is_some());
    table.handed_out_merges.lock().bake_due_since = long_ago;
    assert!(
        table.leaves_bake_to_other_instances(),
        "for as long as an instance runs it"
    );
    let baked = pair.merge(&bake).await;
    assert_eq!(pair.commit(&baked).await, MergeCommitOutcome::Committed);
    pair.assert_rows().await;
}

/// The snapshots past those a due bake needs still go out to an instance that
/// cannot take the bake.
#[tokio::test(flavor = "multi_thread")]
async fn a_due_bake_reserves_its_own_snapshots_only() {
    let config = VortexConfig {
        compaction_background_interval_ms: 600_000,
        compaction_trigger_protected_snapshots: 5,
        bake_deletion_index_trigger: 100,
        ..VortexConfig::default()
    };
    let pair = Pair::configured("handed_out_reserved", 16, config).await;
    let table = &pair.writer.table;
    // One pass, and so the bake, reads less than half of the snapshots.
    let all = table.choose_subset_merge(None, &HashSet::new()).await;
    let all = all.expect("a merge is due");
    let each = all.bytes / u64::try_from(all.inputs.len()).expect("a few");
    let budget = &table.compaction_lock.pass_budget;
    budget.store(each * 6, Ordering::Relaxed);
    let merge = table
        .hand_out_merge(None, false, true)
        .await
        .expect("hand out");
    let merge = merge.expect("a merge of the others");
    assert!(!merge.bake);
    let bake = pair.hand_out().await;
    assert!(bake.bake);
    let ids = |merge: &HandedOutMerge| -> HashSet<String> {
        let inputs = merge.inputs.iter();
        inputs.map(|input| input.snapshot_id.clone()).collect()
    };
    assert!(ids(&merge).is_disjoint(&ids(&bake)));
    for merge in [&merge, &bake] {
        let merged = pair.merge(merge).await;
        assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    }
    pair.assert_rows().await;
}

/// Once no live file needs its deletes, the writer drops them from the location
/// and keeps them in memory. A replica still merges what is written after them.
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_merges_after_the_writer_retired_its_deletes() {
    let config = VortexConfig {
        compaction_background_interval_ms: 600_000,
        compaction_trigger_protected_snapshots: 5,
        ..VortexConfig::default()
    };
    let mut pair = Pair::configured("handed_out_retired_deletes", 6, config).await;
    let table = Arc::clone(&pair.writer.table);
    // New keys record no delete, so its threshold is above the newest one.
    pair.upsert(5000, 5099, 40).await;
    let merge = pair.hand_out().await;
    let newest = table.deletion_index_max_sequence();
    assert_eq!(merge.newest_delete, newest);
    assert!(
        merge
            .inputs
            .iter()
            .any(|input| Some(input.threshold) > newest)
    );
    let mut ahead = merge.clone();
    ahead.newest_delete = newest.map(|newest| newest + 1);
    let refused = pair.replica.table.run_handed_out_merge(ahead).await;
    assert!(refused.expect("run").is_none(), "it lacks that delete");
    let merged = pair.merge(&merge).await;
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    table.sweep_orphaned_deletion_vectors(1, 1000).await;
    let id = table.table_id();
    let durable = table.catalog.get_table_delete_files(id).await;
    assert!(durable.expect("delete files").is_empty());
    assert!(table.pk_deletion_snapshot().delete_len() > 0);
    for batch in 0..6 {
        let first = 10_000 + batch * 100;
        pair.upsert(first, first + 99, 50 + batch).await;
    }
    let merge = pair.hand_out().await;
    assert_eq!(table.deletion_index_max_sequence(), newest);
    assert_eq!(merge.newest_delete, None);
    let merged = pair.merge(&merge).await;
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Committed);
    pair.assert_rows().await;
}

/// The snapshots of a lost merge are the writer's, and the others still go out.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_merge_leaves_the_others_to_other_instances() {
    let config = VortexConfig {
        compaction_background_interval_ms: 600_000,
        compaction_trigger_protected_snapshots: 5,
        ..VortexConfig::default()
    };
    let mut pair = Pair::configured("handed_out_beside_lost", 6, config).await;
    let lost = pair.hand_out().await;
    for batch in 0..6 {
        let first = 1000 + batch * 50;
        pair.upsert(first, first + 99, 10 + batch).await;
    }
    pair.expire_all();
    let _writer_waits = pair.writer.table.compaction_lock.lock.read().await;
    let next = pair.hand_out().await;
    assert!(next.inputs.iter().all(|input| {
        lost.inputs
            .iter()
            .all(|own| own.snapshot_id != input.snapshot_id)
    }));
}

/// How far behind the location the runtime lets a replica's queries read, unless
/// configured.
const DEFAULT_VIEW_LAG: Duration = Duration::from_secs(1);

/// Three instances over one store, and a table without a primary key: the
/// writer, and two that stage appends for it and merge its small files. The
/// second serves its queries up to [`DEFAULT_VIEW_LAG`] late.
struct Trio {
    name: &'static str,
    bucket: Arc<dyn ObjectStore>,
    /// `bucket`, to hold its requests.
    faults: Arc<FaultStore>,
    data_url: String,
    key: Vec<PartitionKeyField>,
    writer: Instance,
    others: [Instance; 2],
    /// The rows staged and committed so far, less those deleted.
    expected: Vec<(i64, i64)>,
    next_batch: u64,
}

impl Trio {
    /// Every append is a data file, and the writer runs a pass only where a test
    /// asks for one.
    async fn with_batches(name: &'static str, batches: u64) -> Self {
        Self::laid_out(name, batches, Vec::new(), VortexConfig::default()).await
    }

    /// Partitioned by `key`, in the file layout of `config`.
    async fn laid_out(
        name: &'static str,
        batches: u64,
        key: Vec<PartitionKeyField>,
        config: VortexConfig,
    ) -> Self {
        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let bucket = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let catalog = open_catalog(&bucket, Access::Writer).await;
        let data_url = format!(
            "s3://bucket/{}/{}/data",
            catalog.datasets_prefix(),
            new_dataset_folder(name)
        );
        let ctx = SessionContext::new();
        let written = builder(&bucket, &data_url, &catalog, &ctx)
            .with_partition_key(key.clone())
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema: keyless_schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    compaction_trigger_files: 4,
                    // Small files of a few rows are due once there are this many.
                    compaction_max_files_per_pick: 4,
                    compaction_background_interval_ms: 3_600_000,
                    ..config
                },
            })
            .await
            .expect("create the writer's table");
        written
            .post_write_compaction_state
            .store(super::super::COALESCED_TASK_RUNNING, Ordering::SeqCst);
        let writer = Instance::new(name, ctx, written);
        let mut others = Vec::new();
        for lag in [Duration::ZERO, DEFAULT_VIEW_LAG] {
            let ctx = SessionContext::new();
            let catalog = open_catalog(&bucket, Access::Replica).await;
            let followed = builder(&bucket, &data_url, &catalog, &ctx)
                .with_partition_key(key.clone())
                .open(name)
                .await
                .expect("open a replica's table");
            followed.set_replica_view_lag(lag);
            others.push(Instance::new(name, ctx, followed));
        }
        let mut trio = Self {
            name,
            bucket,
            faults,
            data_url,
            key,
            writer,
            others: others.try_into().ok().expect("two instances"),
            expected: Vec::new(),
            next_batch: 0,
        };
        for _ in 0..batches {
            trio.append().await;
        }
        trio
    }

    /// One batch of ten rows, staged by the two other instances in turn and
    /// committed by the writer.
    async fn append(&mut self) {
        let staged = self.stage().await;
        assert_eq!(
            self.writer
                .table
                .commit_staged_files(staged)
                .await
                .expect("commit the batch"),
            StagedCommit::Committed { rows: 10 }
        );
    }

    /// Writes one row through a transaction, which puts it in a snapshot of its own.
    async fn write_in_a_transaction(&mut self) {
        let table = Arc::clone(&self.writer.table);
        let rows = RecordBatch::try_new(
            keyless_schema(),
            vec![
                Arc::new(Int64Array::from(vec![-1])),
                Arc::new(Int64Array::from(vec![5])),
            ],
        )
        .expect("a batch");
        let txn = crate::CayenneTransaction::new();
        let token = table.transaction_write_token().await;
        txn.register(
            table.table_id().to_string(),
            token.clone(),
            table.clone_for_write_operations(),
        );
        let stream =
            RecordBatchStreamAdapter::new(keyless_schema(), futures::stream::iter([Ok(rows)]));
        let staged = table
            .begin_staged_upsert_occ(token, Box::pin(stream), 1)
            .await;
        txn.set_staged(table.table_id(), staged.expect("stage the row"));
        txn.commit().await.expect("commit");
        self.expected.insert(0, (-1, 5));
    }

    /// The next batch, which the writer has yet to commit.
    async fn stage(&mut self) -> StagedBatch {
        let batch = self.next_batch;
        self.next_batch += 1;
        let first = i64::try_from(batch).expect("few batches") * 10;
        let ids: Vec<i64> = (first..first + 10).collect();
        let values: Vec<i64> = ids.iter().map(|id| id * 37 % 101).collect();
        let rows = RecordBatch::try_new(
            keyless_schema(),
            vec![
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(Int64Array::from(values.clone())),
            ],
        )
        .expect("a batch");
        let stream = Box::pin(RecordBatchStreamAdapter::new(
            keyless_schema(),
            futures::stream::iter(vec![Ok(rows)]),
        ));
        let staged = self.others[usize::from(batch % 2 == 1)]
            .table
            .stage_append_files(
                stream,
                StagedBatchId {
                    slice: format!("batch-{batch}"),
                    number: 1,
                },
            )
            .await
            .expect("stage the batch");
        self.expected.extend(ids.into_iter().zip(values));
        staged
    }

    /// A merge of every small file that is free.
    async fn hand_out(&self) -> Option<HandedOutMerge> {
        self.hand_out_within(None).await
    }

    /// A merge of four small files, to an instance with room for no more.
    async fn hand_out_four(&self) -> Option<HandedOutMerge> {
        let table = &self.writer.table;
        let files = table
            .list_snapshot_files_with_sizes(&table.get_current_snapshot_id())
            .await
            .expect("list the files");
        let largest = files.iter().map(|(_, size)| *size).max().expect("a file");
        self.hand_out_within(Some(4 * largest)).await
    }

    async fn hand_out_within(&self, max_bytes: Option<u64>) -> Option<HandedOutMerge> {
        let merge = self
            .writer
            .table
            .hand_out_merge(max_bytes, true, true)
            .await
            .expect("hand out")?;
        Some(HandedOutMerge::from_bytes(self.name, &merge.to_bytes()).expect("decode the hand-out"))
    }

    async fn merge(&self, instance: usize, merge: &HandedOutMerge) -> MergedSnapshot {
        let merged = self.others[instance]
            .table
            .run_handed_out_merge(merge.clone())
            .await
            .expect("merge on another instance")
            .expect("it holds the files");
        MergedSnapshot::from_bytes(self.name, &merged.to_bytes()).expect("decode the merge")
    }

    async fn commit(&self, merged: &MergedSnapshot) -> MergeCommitOutcome {
        self.writer
            .table
            .commit_handed_out_merge(merged)
            .await
            .expect("a definite outcome")
    }

    /// Deletes one row of the first file `merge` reads.
    async fn delete_one_row_of(&mut self, merge: &HandedOutMerge) {
        let id = self.first_id_of(merge).await;
        self.delete(id, id).await;
    }

    /// Deletes every row of the first file `merge` reads, as an expiry deletes the
    /// rows past their time.
    async fn delete_file_of(&mut self, merge: &HandedOutMerge) {
        let id = self.first_id_of(merge).await;
        self.delete(id, id + 9).await;
    }

    async fn delete(&mut self, first: i64, last: i64) {
        self.writer
            .run(&format!(
                "DELETE FROM {} WHERE id BETWEEN {first} AND {last}",
                self.name
            ))
            .await;
        self.expected.retain(|(id, _)| !(first..=last).contains(id));
    }

    /// The first id of the first file `merge` reads: the batches commit in order,
    /// so a file's place in the table's order names its batch.
    async fn first_id_of(&self, merge: &HandedOutMerge) -> i64 {
        let table = &self.writer.table;
        let mut files = table
            .catalog()
            .get_snapshot_files(table.table_id(), &table.get_current_snapshot_id())
            .await
            .expect("read the manifest");
        files.sort_by_key(|file| file.min_sequence);
        let name = &merge.inputs[0].files[0].name;
        let place = files.iter().position(|file| file.file_path == *name);
        i64::try_from(place.expect("a current file")).expect("few files") * 10
    }

    /// The lowest and highest sequence of the current snapshot's files `names`.
    async fn sequences(&self, names: &BTreeSet<String>) -> (i64, i64) {
        let table = &self.writer.table;
        let files = table
            .catalog()
            .get_snapshot_files(table.table_id(), &table.get_current_snapshot_id())
            .await
            .expect("read the manifest");
        let these = || files.iter().filter(|file| names.contains(&file.file_path));
        assert_eq!(these().count(), names.len());
        (
            these().map(|file| file.min_sequence).min().expect("files"),
            these().map(|file| file.max_sequence).max().expect("files"),
        )
    }

    /// The writer answers a count and a sum of `v` as the oracle does, with a filter
    /// that keeps file statistics from answering it.
    async fn assert_totals(&self) {
        let state = SessionStateBuilder::new_from_existing(self.writer.ctx.state())
            .with_physical_optimizer_rule(Arc::new(CayenneFileAggregateCacheRewriter::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);
        let sql = format!(
            "SELECT count(*), sum(v) FROM {} WHERE v % 7 <> 3",
            self.name
        );
        let plan = ctx
            .sql(&sql)
            .await
            .expect("plan the aggregate")
            .create_physical_plan()
            .await
            .expect("a physical plan");
        let shown = datafusion::physical_plan::displayable(plan.as_ref())
            .indent(false)
            .to_string();
        assert!(shown.contains("CayenneFileAggregateExec"), "{shown}");
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .expect("run the aggregate");
        let total = |column: usize| {
            batches[0]
                .column(column)
                .as_primitive::<Int64Type>()
                .value(0)
        };
        let kept = || self.expected.iter().map(|(_, v)| *v).filter(|v| v % 7 != 3);
        let rows = i64::try_from(kept().count()).expect("few rows");
        assert_eq!((total(0), total(1)), (rows, kept().sum::<i64>()));
    }

    fn expire_claims(&self) {
        let table = &self.writer.table;
        for assigned in table.handed_out_merges.lock().assigned.values_mut() {
            assigned.expires_at = Instant::now();
        }
    }

    /// How the table's small-file merges ended, wherever they ran.
    fn outcomes(&self) -> Vec<CompactionOutcome> {
        recorded_compactions::take(self.name)
            .into_iter()
            .filter(|(kind, _)| *kind == CompactionKind::SubsetCurrent)
            .map(|(_, outcome)| outcome)
            .filter(|outcome| !outcome.as_str().starts_with("declined_"))
            .collect()
    }

    /// The names of the current snapshot's files, as its writer committed them.
    async fn files(&self) -> BTreeSet<String> {
        let table = &self.writer.table;
        table
            .catalog()
            .get_snapshot_files(table.table_id(), &table.get_current_snapshot_id())
            .await
            .expect("read the manifest")
            .into_iter()
            .map(|file| file.file_path)
            .collect()
    }

    /// What the dataset records of each of its files, but for its name.
    async fn records(&self) -> Vec<String> {
        let table = &self.writer.table;
        let mut records: Vec<String> = table
            .catalog()
            .get_snapshot_files(table.table_id(), &table.get_current_snapshot_id())
            .await
            .expect("read the manifest")
            .into_iter()
            .map(|file| {
                format!(
                    "{} rows, {}..={}, {:?}, {:?}",
                    file.row_count,
                    file.min_sequence,
                    file.max_sequence,
                    file.partition_values,
                    file.recorded_statistics.expect("statistics")
                )
            })
            .collect();
        records.sort();
        records
    }

    /// The files `merged` names are left to the orphan sweep, which waits for any
    /// commit of them.
    async fn assert_stored(&self, merged: &MergedSnapshot) {
        let data = self
            .writer
            .table
            .data_files_prefix(&merged.id)
            .expect("a data prefix")
            .expect("in a store");
        for file in &merged.outputs {
            let file = crate::object_child(&data, &file.name);
            self.bucket.head(&file).await.expect("the merged file");
        }
    }

    /// Every instance, and one that opens the location now, serve the oracle.
    async fn assert_rows(&self) {
        assert_eq!(
            self.writer.rows(self.name).await,
            self.expected,
            "the writer"
        );
        assert_eq!(
            self.others[0].rows(self.name).await,
            self.expected,
            "a replica"
        );
        let deadline = Instant::now() + DEFAULT_VIEW_LAG * 10;
        loop {
            let rows = self.others[1].rows(self.name).await;
            if rows == self.expected {
                break;
            }
            assert!(Instant::now() < deadline, "a late replica: {rows:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let ctx = SessionContext::new();
        let catalog = open_catalog(&self.bucket, Access::Replica).await;
        let opened = builder(&self.bucket, &self.data_url, &catalog, &ctx)
            .with_partition_key(self.key.clone())
            .open(self.name)
            .await
            .expect("open the location again");
        let opened = Instance::new(self.name, ctx, opened);
        assert_eq!(
            opened.rows(self.name).await,
            self.expected,
            "a new instance"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn last_merge_on_a_replica_recuts_compressed_files_before_commit() {
    let trio = Trio::with_batches("wide_replica", 10).await;
    let writer = &trio.writer.table;
    let files = writer
        .list_snapshot_files_with_sizes(&writer.get_current_snapshot_id())
        .await
        .expect("list inputs");
    let smallest = files.iter().map(|(_, size)| *size).min().expect("input");
    let target = smallest * 2;
    for instance in [&trio.writer, &trio.others[0]] {
        instance
            .table
            .context
            .test_wide_last_merge
            .store(true, Ordering::Relaxed);
        instance
            .table
            .context
            .set_compaction_picker(4, i64::try_from(target).expect("small target"));
    }
    let merge = trio.hand_out().await.expect("a Mid merge");
    assert_eq!(input_names(&merge).len(), 4);
    let tiers = writer.context.compaction_picker_config().tiers;
    assert_eq!(tiers.last_merge_files(merge.input_bytes()), 2);
    let merged = trio.merge(0, &merge).await;
    // The tiny inputs mostly hold footers. Two cuts would both fall below the floor.
    assert_eq!(merged.outputs.len(), 1);
    assert_eq!(merged.rows_written, 40);
    assert_eq!(trio.commit(&merged).await, MergeCommitOutcome::Committed);
    assert_eq!(trio.files().await.len(), 7);
    trio.assert_rows().await;
}

fn input_names(merge: &HandedOutMerge) -> BTreeSet<String> {
    merge
        .inputs
        .iter()
        .flat_map(|input| &input.files)
        .map(|file| file.name.clone())
        .collect()
}

fn output_names(merged: &MergedSnapshot) -> BTreeSet<String> {
    merged
        .outputs
        .iter()
        .map(|file| file.name.clone())
        .collect()
}

fn keyless_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

/// Small files of a table without a primary key are merged by an instance that
/// does not write it, while the writer runs no pass. The merged files keep the
/// place their rows had in the table's order, and a second return commits
/// nothing again.
#[tokio::test(flavor = "multi_thread")]
async fn another_instance_merges_the_small_files_of_a_table_without_a_key() {
    let mut trio = Trio::with_batches("handed_out_small_files", 8).await;
    let before = trio.files().await;
    assert_eq!(before.len(), 8, "one file a batch");
    let merge = trio
        .hand_out_four()
        .await
        .expect("a merge of small files is due");
    let inputs = input_names(&merge);
    assert!(inputs.len() >= 2 && inputs.is_subset(&before), "{inputs:?}");
    let sequences = trio.sequences(&inputs).await;
    let merged = trio.merge(0, &merge).await;
    trio.append().await;
    assert_eq!(trio.commit(&merged).await, MergeCommitOutcome::Committed);
    let after = trio.files().await;
    assert!(after.is_disjoint(&inputs), "{after:?}");
    assert_eq!(
        after.len(),
        before.len() + 1 - inputs.len() + merged.outputs.len()
    );
    assert_eq!(trio.sequences(&output_names(&merged)).await, sequences);
    trio.assert_rows().await;
    // The first return's record is gone: the dataset itself shows the commit.
    assert_eq!(
        trio.commit(&merged).await,
        MergeCommitOutcome::AlreadyCommitted
    );
    assert_eq!(trio.files().await, after);
    trio.assert_rows().await;
    assert_eq!(trio.outcomes(), [CompactionOutcome::Committed]);
}

/// A repeated aggregate reads no merged file again: its answers for the files a
/// merge replaced become the merged file's, whether another instance or the
/// writer ran the merge. Those of a file a delete took rows from do not.
#[tokio::test(flavor = "multi_thread")]
async fn a_merged_file_keeps_the_aggregates_of_the_files_it_replaces() {
    for (name, by_writer, delete) in [
        ("small_files_aggregates", false, false),
        ("small_files_aggregates_writer", true, false),
        ("small_files_aggregates_deleted", false, true),
    ] {
        let mut trio = Trio::with_batches(name, 8).await;
        for _ in 0..3 {
            trio.assert_totals().await;
        }
        let table = Arc::clone(&trio.writer.table);
        let cached = table.file_aggregate_cache_counters();
        assert!(cached.hits >= 8, "every file has an answer: {cached:?}");
        let before = trio.files().await;
        let merge = trio.hand_out_four().await.expect("a merge is due");
        if delete {
            trio.delete_one_row_of(&merge).await;
        }
        if by_writer {
            assert!(
                table
                    .compact_current_snapshot_small_files()
                    .await
                    .expect("the writer's share")
            );
        } else {
            let merged = trio.merge(0, &merge).await;
            assert_eq!(merged.outputs.len(), 1);
            assert_eq!(trio.commit(&merged).await, MergeCommitOutcome::Committed);
        }
        let written = trio.files().await.difference(&before).count();
        assert_eq!(written, 1, "{name}");
        let committed = table.file_aggregate_cache_counters();
        trio.assert_totals().await;
        let after = table.file_aggregate_cache_counters();
        assert_eq!(
            (
                committed.carried - cached.carried,
                after.fills - committed.fills
            ),
            if delete { (0, 1) } else { (1, 0) },
            "(answers kept, files read again) of {name}: {after:?}"
        );
    }
}

/// Instances that ask together and the writer merge different files at the same
/// time, and what the others return commits while the writer still merges.
#[tokio::test(flavor = "multi_thread")]
async fn the_writer_and_two_instances_merge_different_files_at_once() {
    let trio = Trio::with_batches("small_files_shared", 16).await;
    let (first, second) = tokio::join!(trio.hand_out_four(), trio.hand_out_four());
    let first = first.expect("a merge for the first instance");
    let second = second.expect("a merge for the second instance");
    assert!(input_names(&first).is_disjoint(&input_names(&second)));
    let merged = [trio.merge(0, &first).await, trio.merge(1, &second).await];
    let table = &trio.writer.table;
    let returned = Arc::new(parking_lot::Mutex::new(Vec::new()));
    *table.test_subset_rewrite_pre_scan_hook.lock() = Some(Box::new({
        let table = Arc::clone(table);
        let returned = Arc::clone(&returned);
        let merged = merged.clone();
        move || {
            Box::pin(async move {
                for merged in &merged {
                    let outcome = tokio::time::timeout(
                        Duration::from_secs(20),
                        table.commit_handed_out_merge(merged),
                    )
                    .await
                    .map(|outcome| outcome.expect("a definite outcome"));
                    returned.lock().push(outcome.ok());
                }
            })
        }
    }));
    let before = trio.files().await;
    assert!(
        table
            .compact_current_snapshot_small_files()
            .await
            .expect("the writer's share")
    );
    assert_eq!(
        *returned.lock(),
        [
            Some(MergeCommitOutcome::Committed),
            Some(MergeCommitOutcome::Committed)
        ],
        "a return does not wait for the writer's merge"
    );
    let after = trio.files().await;
    let replaced: BTreeSet<String> = before.difference(&after).cloned().collect();
    let theirs: BTreeSet<String> = &input_names(&first) | &input_names(&second);
    assert!(theirs.is_subset(&replaced));
    assert!(
        replaced.len() >= theirs.len() + 2,
        "the writer merged others"
    );
    assert!(
        table
            .handed_out_merges
            .lock()
            .small_files
            .held
            .lock()
            .is_empty()
    );
    trio.assert_rows().await;
    assert_eq!(trio.outcomes(), [CompactionOutcome::Committed; 3]);
}

/// A merge the writer runs beside other instances and loses to a delete runs again with
/// no further write or request (#18475).
#[tokio::test(flavor = "multi_thread")]
async fn the_writers_share_lost_to_a_delete_is_retried() {
    let mut trio = Trio::with_batches("small_files_share_lost", 8).await;
    assert!(
        trio.hand_out_within(Some(1)).await.is_none(),
        "an instance asks, with room for no file"
    );
    let table = Arc::clone(&trio.writer.table);
    assert!(table.other_instances_merge_small_files());
    // The appends' maintenance would run a pass of its own.
    let drained = table.flush_pending_maintenance().await;
    drained.expect("drain the appends' maintenance");
    table
        .manifest_rebuild_pending
        .store(false, Ordering::Release);
    let seeded = trio.files().await;
    *table.test_subset_rewrite_pre_scan_hook.lock() = Some(Box::new({
        let (ctx, name) = (trio.writer.ctx.clone(), trio.name);
        move || {
            Box::pin(async move {
                let delete = format!("DELETE FROM {name} WHERE id % 10 = 0");
                let delete = ctx.sql(&delete).await.expect("plan the delete");
                delete.collect().await.expect("delete");
            })
        }
    }));
    trio.expected.retain(|(id, _)| id % 10 != 0);
    table
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_IDLE, Ordering::SeqCst);
    let committed = table.compact_current_snapshot_small_files().await;
    assert!(!committed.expect("a pass"), "the delete aborts the merge");
    let mut outcomes = trio.outcomes();
    let ran = tokio::time::timeout(Duration::from_secs(10), async {
        while outcomes.len() < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            outcomes.extend(trio.outcomes());
        }
    });
    ran.await.expect("a merge follows the lost one");
    assert_eq!(
        outcomes,
        [
            CompactionOutcome::AbortedConcurrentChange,
            CompactionOutcome::Committed
        ]
    );
    assert!(
        trio.files().await.is_disjoint(&seeded),
        "it merged the files"
    );
    trio.assert_rows().await;
}

/// A delete the instance reads with the files is applied; the merged files do
/// not hold its rows, and its vectors go with the inputs.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_before_the_read_is_applied_by_the_merge() {
    for (name, instance) in [
        ("small_files_deleted_before", 0),
        ("small_files_deleted_before_late", 1),
    ] {
        let mut trio = Trio::with_batches(name, 8).await;
        // Its queries read this version for a while yet.
        trio.others[instance].rows(name).await;
        let merge = trio.hand_out().await.expect("a merge is due");
        trio.delete_one_row_of(&merge).await;
        let merged = trio.merge(instance, &merge).await;
        assert_eq!(merged.rows_deleted, 1);
        trio.assert_rows().await;
        assert_eq!(trio.commit(&merged).await, MergeCommitOutcome::Committed);
        trio.assert_rows().await;
        let table = &trio.writer.table;
        assert!(
            table
                .catalog()
                .get_table_delete_files(table.table_id())
                .await
                .expect("read the deletes")
                .is_empty()
        );
    }
}

/// A delete of a merged file's row after the instance read it drops the merge:
/// the deleted row must not come back. The files are merged by a later pick.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_after_the_read_drops_the_merge() {
    for (name, whole_file) in [
        ("small_files_deleted_after", false),
        ("small_files_file_deleted_after", true),
    ] {
        let mut trio = Trio::with_batches(name, 8).await;
        let merge = trio.hand_out().await.expect("a merge is due");
        let merged = trio.merge(0, &merge).await;
        if whole_file {
            trio.delete_file_of(&merge).await;
        } else {
            trio.delete_one_row_of(&merge).await;
        }
        let before = trio.files().await;
        assert_eq!(trio.commit(&merged).await, MergeCommitOutcome::Overtaken);
        assert_eq!(trio.files().await, before);
        trio.assert_stored(&merged).await;
        trio.assert_rows().await;
        let again = trio.hand_out().await.expect("a merge is due again");
        let merged = trio.merge(1, &again).await;
        assert_eq!(trio.commit(&merged).await, MergeCommitOutcome::Committed);
        trio.assert_rows().await;
    }
}

/// Another change took an input: an overwrite of the table, or a rewrite of all
/// its files.
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_whose_input_is_gone_is_dropped() {
    for (name, overwrite) in [
        ("small_files_overwritten", true),
        ("small_files_rewritten", false),
    ] {
        let mut trio = Trio::with_batches(name, 8).await;
        let merge = trio.hand_out().await.expect("a merge is due");
        let merged = trio.merge(0, &merge).await;
        if overwrite {
            trio.writer
                .run(&format!("INSERT OVERWRITE {name} VALUES (1, 7), (2, 7)"))
                .await;
            trio.expected = vec![(1, 7), (2, 7)];
        } else {
            // The claim ran out, and the writer merged the inputs.
            trio.expire_claims();
            while !trio.files().await.is_disjoint(&input_names(&merge)) {
                assert!(
                    trio.writer
                        .table
                        .compact_current_snapshot_small_files()
                        .await
                        .expect("the writer merges what came back")
                );
            }
        }
        let before = trio.files().await;
        assert_eq!(trio.commit(&merged).await, MergeCommitOutcome::Overtaken);
        assert_eq!(trio.files().await, before);
        trio.assert_stored(&merged).await;
        trio.assert_rows().await;
    }
}

/// The files another instance merged are recorded as those the writer merges
/// itself: the same rows, sequences, partition values and statistics, in the
/// table's sort order.
#[tokio::test(flavor = "multi_thread")]
async fn small_files_another_instance_merged_are_recorded_as_the_writers_own() {
    let by_parity = || {
        vec![PartitionKeyField {
            name: "parity".to_string(),
            expression: "id % 2".to_string(),
            expr: datafusion::prelude::col("id") % datafusion::prelude::lit(2_i64),
        }]
    };
    for (theirs, own, key, sorted) in [
        ("small_files_theirs", "small_files_own", vec![], vec![]),
        (
            "small_files_theirs_by_key",
            "small_files_own_by_key",
            by_parity(),
            vec![],
        ),
        (
            "small_files_theirs_sorted",
            "small_files_own_sorted",
            vec![],
            vec!["v".to_string()],
        ),
    ] {
        let config = || VortexConfig {
            sort_columns: sorted.clone(),
            ..VortexConfig::default()
        };
        let theirs = Trio::laid_out(theirs, 4, key.clone(), config()).await;
        let own = Trio::laid_out(own, 4, key.clone(), config()).await;
        assert_eq!(theirs.records().await, own.records().await);
        let unmerged = own.files().await.len();
        let merge = theirs.hand_out().await.expect("a merge is due");
        let merged = theirs.merge(1, &merge).await;
        assert_eq!(theirs.commit(&merged).await, MergeCommitOutcome::Committed);
        assert!(
            own.writer
                .table
                .compact_current_snapshot_small_files()
                .await
                .expect("the writer's pass")
        );
        assert!(own.files().await.len() < unmerged);
        assert_eq!(theirs.records().await, own.records().await);
        theirs.assert_rows().await;
        let tagged = merged
            .outputs
            .iter()
            .all(|file| file.partition_values.is_some());
        assert_eq!(tagged, !key.is_empty());
        if !sorted.is_empty() {
            assert_eq!(merged.outputs.len(), 1);
            let stored = theirs.writer.stored_values(theirs.name).await;
            assert_eq!(stored.len(), 40);
            assert!(stored.is_sorted(), "{stored:?}");
        }
    }
}

/// Writers are held from the check of the deletes on a merge's inputs until its
/// record is written: a delete that comes while the record is being written waits
/// for it, and then deletes the row from the merged file.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_while_the_merge_is_recorded_waits_for_it() {
    let mut trio = Trio::with_batches("small_files_deleted_during", 8).await;
    let merge = trio.hand_out().await.expect("a merge is due");
    let id = trio.first_id_of(&merge).await;
    let merged = trio.merge(0, &merge).await;
    let faults = Arc::clone(&trio.faults);
    *trio.writer.table.test_in_place_before_buffer_hook.lock() = Some(Box::new({
        let faults = Arc::clone(&faults);
        move || {
            Box::pin(async move {
                faults.arm(
                    Op::Cas,
                    |path| path.filename() == Some("head"),
                    Fault::Stall,
                );
            })
        }
    }));
    let commit = tokio::spawn({
        let table = Arc::clone(&trio.writer.table);
        async move { table.commit_handed_out_merge(&merged).await }
    });
    let record = tokio::time::timeout(Duration::from_secs(30), faults.wait_held(None))
        .await
        .expect("the record is being written");
    let table = &trio.writer.table;
    assert!(
        table.write_lock_arc().try_lock_owned().is_err()
            && table.visibility_lock_arc().try_lock_owned().is_err(),
        "no write starts before the record is written"
    );
    let delete = tokio::spawn({
        let ctx = trio.writer.ctx.clone();
        let sql = format!("DELETE FROM {} WHERE id = {id}", trio.name);
        async move { ctx.sql(&sql).await.expect("plan").collect().await }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!delete.is_finished(), "the commit holds writes off");
    faults.deliver(record).await.expect("the record lands");
    faults.respond(record).expect("the write is answered");
    let committed = commit.await.expect("join").expect("a definite outcome");
    assert_eq!(committed, MergeCommitOutcome::Committed);
    delete.await.expect("join").expect("delete");
    trio.expected.retain(|(deleted, _)| *deleted != id);
    trio.assert_rows().await;
}

/// An instance that stops being the writer while a commit waits for its writers
/// commits nothing, and leaves the files to whoever writes the dataset next.
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_that_waited_for_writers_checks_again_who_writes() {
    let trio = Trio::with_batches("small_files_writer_left", 8).await;
    let merge = trio.hand_out().await.expect("a merge is due");
    let merged = trio.merge(0, &merge).await;
    let before = trio.files().await;
    let table = Arc::clone(&trio.writer.table);
    let writers = table.write_lock_arc();
    let write = Arc::clone(&writers).lock_owned().await;
    let idle = Arc::strong_count(&writers);
    let commit = tokio::spawn({
        let table = Arc::clone(&table);
        let merged = merged.clone();
        async move { table.commit_handed_out_merge(&merged).await }
    });
    tokio::time::timeout(Duration::from_secs(30), async {
        while Arc::strong_count(&writers) == idle {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the commit waits for the writers");
    assert!(table.table_writes.suspend(), "the gate was open");
    drop(write);
    let outcome = commit.await.expect("join").expect("a definite outcome");
    assert_eq!(outcome, MergeCommitOutcome::NotWriter);
    assert_eq!(trio.files().await, before);
    trio.assert_stored(&merged).await;
}

/// A file a write put in the current snapshot, whose commit is still to come, is
/// handed to no instance, and does not keep the committed files from one.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_no_commit_names_is_not_handed_out() {
    let trio = Trio::with_batches("small_files_uncommitted", 8).await;
    let table = &trio.writer.table;
    let current = table.get_current_snapshot_id();
    let written = "01b0000000000000000000000000000d_00000.vortex";
    table
        .uncommitted_files()
        .note(&current, written, 8, WrittenFileRecord::default());
    let listed = table
        .list_snapshot_files_with_sizes(&current)
        .await
        .expect("list the files");
    assert!(listed.iter().any(|(name, _)| name == written));
    let merge = trio.hand_out().await.expect("the committed files are due");
    assert_eq!(input_names(&merge), trio.files().await);
    let merged = trio.merge(0, &merge).await;
    assert_eq!(trio.commit(&merged).await, MergeCommitOutcome::Committed);
    table.uncommitted_files().forget(&current);
    trio.assert_rows().await;
}

/// An overwrite between the hand-out and the read leaves nothing to merge.
#[tokio::test(flavor = "multi_thread")]
async fn small_files_overwritten_before_the_read_are_not_merged() {
    for (name, instance) in [
        ("small_files_overwritten_before", 0),
        ("small_files_overwritten_before_late", 1),
    ] {
        let mut trio = Trio::with_batches(name, 8).await;
        trio.others[instance].rows(name).await;
        let merge = trio.hand_out().await.expect("a merge is due");
        trio.writer
            .run(&format!("INSERT OVERWRITE {name} VALUES (1, 7), (2, 7)"))
            .await;
        trio.expected = vec![(1, 7), (2, 7)];
        let merged = trio.merge(instance, &merge).await;
        assert_eq!(merged.outputs.len(), 0);
        assert_eq!(trio.commit(&merged).await, MergeCommitOutcome::Overtaken);
        trio.assert_rows().await;
        assert_eq!(
            trio.outcomes(),
            [CompactionOutcome::AbortedConcurrentChange]
        );
    }
}

/// An expiry that takes a whole file of a merge, before the instance reads it or
/// after, is another change that overtook it, not a fault of the instance: a fault
/// has it pause. The files left are due again at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_that_lost_a_file_to_an_expiry_is_overtaken() {
    for (name, before_the_read) in [
        ("small_files_expired_before", true),
        ("small_files_expired_after", false),
    ] {
        let mut trio = Trio::with_batches(name, 6).await;
        let merge = trio.hand_out().await.expect("a merge is due");
        let lost = &merge.inputs[0].files[0].name;
        let merged = if before_the_read {
            trio.delete_file_of(&merge).await;
            trio.merge(1, &merge).await
        } else {
            let merged = trio.merge(1, &merge).await;
            trio.delete_file_of(&merge).await;
            merged
        };
        assert!(!trio.files().await.contains(lost), "the whole file left");
        assert_eq!(trio.commit(&merged).await, MergeCommitOutcome::Overtaken);
        trio.assert_rows().await;
        let again = trio.hand_out().await.expect("the others are due again");
        let left: BTreeSet<String> = input_names(&merge)
            .into_iter()
            .filter(|name| name != lost)
            .collect();
        assert!(!input_names(&again).is_disjoint(&left));
        let merged = trio.merge(0, &again).await;
        assert_eq!(trio.commit(&merged).await, MergeCommitOutcome::Committed);
        trio.assert_rows().await;
    }
}

/// The claim on files of which one left ends with the next pick, before its time:
/// the instance that took them may be gone.
#[tokio::test(flavor = "multi_thread")]
async fn the_claim_on_a_merge_that_lost_a_file_ends() {
    let mut trio = Trio::with_batches("small_files_claim_ends", 5).await;
    let merge = trio.hand_out_four().await.expect("a merge is due");
    assert_eq!(input_names(&merge).len(), 4);
    assert!(trio.hand_out().await.is_none(), "one file is left");
    trio.delete_file_of(&merge).await;
    let again = trio.hand_out().await.expect("four files are free");
    assert_eq!(input_names(&again), trio.files().await);
}

/// An instance that does not say it merges current files, as one on an earlier
/// version, is handed none, and does not count as one that merges them.
#[tokio::test(flavor = "multi_thread")]
async fn an_instance_that_cannot_merge_small_files_is_handed_none() {
    let trio = Trio::with_batches("small_files_unknown", 8).await;
    let table = &trio.writer.table;
    let merge = table.hand_out_merge(None, true, false).await;
    assert!(merge.expect("ask").is_none());
    assert!(!table.other_instances_merge_small_files());
    assert!(trio.hand_out().await.is_some());
    assert!(table.other_instances_merge_small_files());
}

/// An instance gets no more bytes than it says it can read, and nothing when no
/// two files fit.
#[tokio::test(flavor = "multi_thread")]
async fn a_small_file_merge_fits_what_the_instance_can_read() {
    let trio = Trio::with_batches("small_files_room", 8).await;
    let table = &trio.writer.table;
    let sizes = |merge: &HandedOutMerge| -> Vec<u64> {
        merge.inputs[0].files.iter().map(|file| file.size).collect()
    };
    let largest = table
        .list_snapshot_files_with_sizes(&table.get_current_snapshot_id())
        .await
        .expect("list the files")
        .into_iter()
        .map(|(_, size)| size)
        .max()
        .expect("files");
    let ask = |max_bytes| table.hand_out_merge(Some(max_bytes), true, true);
    assert!(ask(largest).await.expect("ask").is_none(), "one file");
    let room = largest * 2;
    let two = ask(room).await.expect("ask").expect("two files fit");
    assert_eq!(sizes(&two).len(), 2);
    assert!(two.input_bytes() <= room);
    let rest = trio.hand_out().await.expect("more are due");
    assert!(sizes(&rest).len() > 2);
    assert!(input_names(&rest).is_disjoint(&input_names(&two)));
}

/// What an instance took and did not return in time goes to the writer without
/// another write, and to no other instance. Until the writer merged it, a late
/// return still commits.
#[tokio::test(flavor = "multi_thread")]
async fn the_writer_takes_back_small_files_that_were_not_returned_in_time() {
    let trio = Trio::with_batches("small_files_expired", 4).await;
    let table = &trio.writer.table;
    let merge = trio.hand_out().await.expect("a merge is due");
    assert_eq!(
        input_names(&merge),
        trio.files().await,
        "it took every file"
    );
    assert!(
        !table
            .compact_current_snapshot_small_files()
            .await
            .expect("a pass"),
        "the writer leaves held files alone"
    );
    let merged = trio.merge(0, &merge).await;
    trio.expire_claims();
    assert!(
        table.other_instances_merge_small_files(),
        "one asked lately"
    );
    assert!(trio.hand_out().await.is_none(), "they are the writer's");
    let hook_ran = Arc::new(parking_lot::Mutex::new(None));
    *table.test_subset_rewrite_pre_scan_hook.lock() = Some(Box::new({
        let table = Arc::clone(table);
        let hook_ran = Arc::clone(&hook_ran);
        let merged = merged.clone();
        move || {
            Box::pin(async move {
                let late = table.commit_handed_out_merge(&merged).await;
                *hook_ran.lock() = Some(late.expect("a definite outcome"));
            })
        }
    }));
    assert!(
        !table
            .compact_current_snapshot_small_files()
            .await
            .expect("the writer merges what came back"),
        "the late return came first"
    );
    assert_eq!(*hook_ran.lock(), Some(MergeCommitOutcome::Committed));
    trio.assert_rows().await;
    assert_eq!(
        trio.outcomes(),
        [
            CompactionOutcome::Expired,
            CompactionOutcome::Committed,
            CompactionOutcome::AbortedConcurrentChange,
        ]
    );
}

/// The first instance can ask while the writer's own pass, which nobody else
/// merged beside when it began, has listed the files. Files committed since are
/// not in that listing, and the claim on them holds.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_that_listed_the_files_earlier_leaves_a_newer_claim_alone() {
    let mut trio = Trio::with_batches("small_files_older_listing", 4).await;
    let listed = trio.files().await;
    let mut staged = Vec::new();
    for _ in 0..4 {
        staged.push(trio.stage().await);
    }
    let table = Arc::clone(&trio.writer.table);
    let taken = Arc::new(parking_lot::Mutex::new(None));
    *table.test_after_small_file_list_hook.lock() = Some(Box::new({
        let table = Arc::clone(&table);
        let taken = Arc::clone(&taken);
        move || {
            Box::pin(async move {
                for batch in staged {
                    table
                        .commit_staged_files(batch)
                        .await
                        .expect("commit a batch");
                }
                *taken.lock() = table
                    .hand_out_merge(None, true, true)
                    .await
                    .expect("hand out");
            })
        }
    }));
    table
        .compact_current_snapshot_small_files()
        .await
        .expect("the writer's pass");
    let merge = taken.lock().take().expect("a merge is due");
    let inputs = input_names(&merge);
    assert!(!inputs.is_subset(&listed), "it reads files committed since");
    assert!(
        table.handed_out_merges.lock().assigned[&merge.id]
            .claim
            .is_some(),
        "its files are still held"
    );
    let merged = trio.merge(0, &merge).await;
    assert_eq!(trio.commit(&merged).await, MergeCommitOutcome::Committed);
    trio.assert_rows().await;
}

/// The change that adds a column to `table`.
fn one_more_column(table: &CayenneTableProvider) -> arrow_tools::schema_evolution::WideningPlan {
    let mut fields: Vec<Field> = keyless_schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect();
    fields.push(Field::new("added", DataType::Int64, true));
    let change = arrow_tools::schema_evolution::classify(
        &table.table_schema(),
        &Schema::new(fields),
        &arrow_tools::schema_evolution::EvolutionContext {
            constraint_columns: &[],
        },
    );
    let arrow_tools::schema_evolution::SchemaEvolution::Widening(plan) = change else {
        panic!("a column more widens the schema");
    };
    plan
}

/// Returns a merge across a change of the dataset's schema that came after the
/// instance merged the files, or before.
async fn a_schema_change_overtakes_a_merge(name: &'static str, merged_before: bool) {
    let trio = Trio::with_batches(name, 4).await;
    let table = &trio.writer.table;
    let merge = trio.hand_out().await.expect("a merge is due");
    let before = if merged_before {
        Some(trio.merge(0, &merge).await)
    } else {
        None
    };
    table
        .evolve_schema_live(&one_more_column(table))
        .await
        .expect("add a column to the live table");
    let merged = match before {
        Some(merged) => merged,
        None => trio.merge(0, &merge).await,
    };
    assert_eq!(
        merged.outputs.is_empty(),
        !merged_before,
        "an instance that read the new schema merges nothing"
    );
    let files = trio.files().await;
    assert_eq!(trio.commit(&merged).await, MergeCommitOutcome::Overtaken);
    assert_eq!(trio.files().await, files);
    assert!(
        trio.hand_out().await.is_some(),
        "its files can be handed out again"
    );
    trio.assert_rows().await;
}

/// A change of the dataset's schema overtakes a merge that read the files before
/// it: the merge did not fail, and its files are free for the next.
#[tokio::test(flavor = "multi_thread")]
async fn a_schema_change_after_the_read_overtakes_the_merge() {
    a_schema_change_overtakes_a_merge("small_files_schema_after", true).await;
}

/// Likewise when the instance would read them after it.
#[tokio::test(flavor = "multi_thread")]
async fn a_schema_change_before_the_read_overtakes_the_merge() {
    a_schema_change_overtakes_a_merge("small_files_schema_before", false).await;
}

/// A schema change that lands while a returned merge waits for the writers leaves
/// the dataset as one that lands after its commit: with the merged files, which
/// hold the rows of those they replaced under the schema they had.
#[tokio::test(flavor = "multi_thread")]
async fn a_schema_change_while_the_commit_waits_loses_no_row() {
    let trio = Trio::with_batches("small_files_schema_during", 4).await;
    let table = Arc::clone(&trio.writer.table);
    let merge = trio.hand_out().await.expect("a merge is due");
    let merged = trio.merge(0, &merge).await;
    // The change stops with the writers held, before the new schema is live.
    let statistics = table.table_statistics_persistence_lock.lock().await;
    let (entered, reached) = tokio::sync::oneshot::channel();
    *table.test_schema_statistics_lock_probe.lock() =
        Some((entered, Arc::new(std::sync::atomic::AtomicBool::new(false))));
    let change = tokio::spawn({
        let table = Arc::clone(&table);
        let plan = one_more_column(&table);
        async move { table.evolve_schema_live(&plan).await }
    });
    tokio::time::timeout(Duration::from_secs(30), reached)
        .await
        .expect("the change reaches its catalog update")
        .expect("the change reports its arrival");
    let writers = table.write_lock_arc();
    let held = Arc::strong_count(&writers);
    let commit = tokio::spawn({
        let table = Arc::clone(&table);
        let merged = merged.clone();
        async move { table.commit_handed_out_merge(&merged).await }
    });
    tokio::time::timeout(Duration::from_secs(30), async {
        while Arc::strong_count(&writers) == held {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the commit waits for the writers");
    drop(statistics);
    change.await.expect("join").expect("add a column");
    let outcome = commit.await.expect("join").expect("a definite outcome");
    assert_eq!(outcome, MergeCommitOutcome::Committed);
    assert_eq!(trio.files().await, output_names(&merged));
    trio.assert_rows().await;
    let without_a_value = format!("{} WHERE added IS NULL", trio.name);
    for instance in [&trio.writer, &trio.others[0]] {
        assert_eq!(instance.rows(&without_a_value).await, trio.expected);
    }
}

/// A merge that is not the one handed out, or whose files or rows are not what
/// it declares, does not commit, and its files go to the writer.
#[tokio::test(flavor = "multi_thread")]
async fn small_files_that_do_not_match_what_was_handed_out_are_refused() {
    let mut trio = Trio::with_batches("small_files_invalid", 8).await;
    let merge = trio.hand_out_four().await.expect("a merge is due");
    trio.delete_one_row_of(&merge).await;
    let merged = trio.merge(0, &merge).await;
    let before = trio.files().await;
    let table = &trio.writer.table;
    let picked = table.handed_out_merges.lock().assigned[&merged.id]
        .files
        .clone();
    let files = merged.current_files.clone().expect("files");
    let changed = |change: &dyn Fn(&mut MergedSnapshot)| {
        let mut merged = merged.clone();
        change(&mut merged);
        merged
    };
    let (other, other_size) = table
        .list_snapshot_files_with_sizes(&table.get_current_snapshot_id())
        .await
        .expect("list the files")
        .into_iter()
        .find(|(name, _)| !files.names.contains(name))
        .expect("a file it did not merge");
    let not_handed_out = "it is not the merge that was handed out";
    let cases = [
        (
            changed(&|merged| {
                merged
                    .current_files
                    .as_mut()
                    .expect("files")
                    .names
                    .pop()
                    .expect("a name");
            }),
            not_handed_out,
        ),
        (
            changed(&|merged| merged.input_ids = vec!["another".to_string()]),
            not_handed_out,
        ),
        (
            changed(&|merged| merged.current_files = None),
            not_handed_out,
        ),
        (
            changed(&|merged| {
                merged.rows_deleted = 0;
                let files = merged.current_files.as_mut().expect("files");
                files.applied_deletes.clear();
            }),
            "and its files hold",
        ),
        (
            changed(&|merged| merged.rows_deleted = 0),
            "and its files hold",
        ),
        (changed(&|merged| merged.rows_written += 1), "and it wrote"),
        (
            changed(&|merged| merged.outputs.push(merged.outputs[0].clone())),
            "one of its files twice",
        ),
        (
            changed(&|merged| merged.outputs[0].size += 1),
            "bytes in storage",
        ),
        (
            changed(&|merged| {
                merged.outputs[0].name.clone_from(&other);
                merged.outputs[0].size = other_size;
            }),
            "the dataset already reads its file",
        ),
    ];
    for (case, reason) in &cases {
        let outcome = trio.commit(case).await;
        assert!(refused(&outcome).contains(reason), "{outcome:?}, {reason}");
        let mut handed_out = table.handed_out_merges.lock();
        assert!(handed_out.small_files.held.lock().is_empty());
        assert!(
            files
                .names
                .iter()
                .all(|name| handed_out.writers.files.contains(name))
        );
        handed_out.assigned.insert(
            merged.id.clone(),
            Assigned {
                claim: None,
                input_ids: merged.input_ids.clone(),
                cutoff: merged.cutoff,
                bake_prefix: None,
                files: picked.clone(),
                expires_at: Instant::now(),
                counted: true,
                committing: false,
            },
        );
    }
    assert_eq!(trio.files().await, before, "nothing was committed");
    trio.assert_rows().await;
    assert_eq!(
        trio.commit(&merged).await,
        MergeCommitOutcome::Committed,
        "the merge itself is valid"
    );
    trio.assert_rows().await;
}

/// A new writer has no record of a merge its predecessor handed out: it does not
/// commit it. It hands the files out again, and the late return leaves that
/// merge alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_writer_does_not_commit_its_predecessors_merge() {
    let mut trio = Trio::with_batches("small_files_new_writer", 8).await;
    let merge = trio.hand_out().await.expect("a merge is due");
    let merged = trio.merge(0, &merge).await;
    let ctx = SessionContext::new();
    let catalog = open_catalog(&trio.bucket, Access::Writer).await;
    let table = builder(&trio.bucket, &trio.data_url, &catalog, &ctx)
        .open(trio.name)
        .await
        .expect("open the new writer's table");
    let new = Instance::new(trio.name, ctx, table);
    let old = std::mem::replace(&mut trio.writer, new);
    let before = trio.files().await;
    let again = trio.hand_out().await.expect("the files are due again");
    assert_eq!(input_names(&again), input_names(&merge));
    let error = trio
        .writer
        .table
        .commit_handed_out_merge(&merged)
        .await
        .expect_err("no definite answer")
        .to_string();
    assert!(error.contains("has no record of it"), "{error}");
    let fenced = old.table.commit_handed_out_merge(&merged).await;
    assert!(
        !matches!(fenced, Ok(MergeCommitOutcome::Committed)),
        "the old writer cannot commit: {fenced:?}"
    );
    assert_eq!(trio.files().await, before);
    trio.assert_rows().await;
    let merged = trio.merge(1, &again).await;
    assert_eq!(trio.commit(&merged).await, MergeCommitOutcome::Committed);
    trio.assert_rows().await;
}

/// While no instance asks for merges, the writer's small-file pass holds the
/// compaction lock alone from before it reads its files until it has committed.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_with_nobody_asking_holds_the_compaction_lock_alone() {
    let trio = Trio::with_batches("small_files_nobody_asks", 8).await;
    let table = &trio.writer.table;
    let before = trio.files().await;
    let held = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let note = |at: &'static str| -> super::super::TestPostCaptureHook {
        let table = Arc::clone(table);
        let held = Arc::clone(&held);
        Box::new(move || {
            Box::pin(async move {
                let alone = table.compaction_lock.lock.try_read().is_err();
                held.lock().push((at, alone));
            })
        })
    };
    *table.test_subset_rewrite_pre_scan_hook.lock() = Some(note("before the read"));
    *table.test_pre_rewrite_commit_hook.lock() = Some(note("after the encode"));
    *table.test_in_place_committed_hook.lock() = Some(note("after the commit"));
    assert!(
        table
            .compact_current_snapshot_small_files()
            .await
            .expect("the writer's pass")
    );
    assert_eq!(
        *held.lock(),
        [
            ("before the read", true),
            ("after the encode", true),
            ("after the commit", true)
        ]
    );
    assert!(trio.files().await.len() < before.len());
    trio.assert_rows().await;
}

/// A transaction's write leaves a snapshot of its own, which only the full rewrite
/// takes into the current one. The writer runs that while other instances ask for merges.
#[tokio::test(flavor = "multi_thread")]
async fn the_writer_folds_a_transactions_files_while_others_ask() {
    let mut trio = Trio::with_batches("small_files_transaction", 0).await;
    trio.write_in_a_transaction().await;
    let table = Arc::clone(&trio.writer.table);
    for _ in 0..8 {
        trio.append().await;
    }
    assert_eq!(
        table.protected_snapshots.load().len(),
        1,
        "premise: its own snapshot"
    );
    assert!(
        trio.hand_out().await.is_none(),
        "no other instance can merge them"
    );
    let merged = table.compact_current_snapshot_small_files().await;
    assert!(merged.expect("a pass"), "the full rewrite ran");
    assert!(table.protected_snapshots.load().is_empty());
    assert!(trio.files().await.len() < 8, "fewer files");
    trio.assert_rows().await;
}

/// Two merges never read one file, and the files of one that ended are free again.
#[tokio::test(flavor = "multi_thread")]
async fn files_a_merge_reads_are_held_from_every_other() {
    let trio = Trio::with_batches("small_files_held", 0).await;
    let table = &trio.writer.table;
    let first = table.hold_current_files(&["a", "b"]).expect("free files");
    assert!(
        table.hold_current_files(&["b", "c"]).is_none(),
        "`b` is held"
    );
    let other = table.hold_current_files(&["c"]).expect("`c` is still free");
    drop(first);
    assert!(table.hold_current_files(&["a", "b"]).is_some());
    assert!(table.hold_current_files(&["c"]).is_none());
    drop(other);
}

/// Only its writer merges a table whose layout takes a rewrite of all its files, or
/// whose files also leave it for the cold tier.
#[tokio::test(flavor = "multi_thread")]
async fn clustered_and_cold_tier_tables_are_merged_by_their_writer_only() {
    let config = VortexConfig {
        cluster_by: vec!["id".to_string(), "v".to_string()],
        ..VortexConfig::default()
    };
    let clustered = Trio::laid_out("small_files_clustered", 8, Vec::new(), config).await;
    assert!(!clustered.writer.table.merges_on_other_instances());
    assert!(clustered.hand_out().await.is_none());

    let plain = Trio::with_batches("small_files_cold", 8).await;
    assert!(plain.writer.table.merges_on_other_instances());
    let mut cold = plain.writer.table.clone_for_write();
    cold.table_metadata.vortex_config.cold_tier_location = Some("s3://bucket/cold".to_string());
    assert!(!cold.merges_on_other_instances());
    let merge = cold.hand_out_merge(None, true, true).await;
    assert!(merge.expect("ask").is_none());
}

/// An instance merges nothing when it does not hold the files as they were handed
/// out, and fails when it did not read all of the dataset's state.
#[tokio::test(flavor = "multi_thread")]
async fn an_instance_merges_only_the_state_that_was_handed_out() {
    let mut trio = Trio::with_batches("small_files_other_state", 8).await;
    let merge = trio.hand_out().await.expect("a merge is due");
    let mut resized = merge.clone();
    resized.inputs[0].files[0].size += 1;
    assert_eq!(trio.merge(0, &resized).await.outputs.len(), 0);

    let replica = Arc::clone(&trio.others[0].table);
    let incomplete = &replica.replica_catalog_reload_incomplete;
    incomplete.store(true, Ordering::Release);
    let error = replica
        .merge_small_files(&merge, RanOn::Replica)
        .await
        .expect_err("its state is incomplete");
    assert!(error.to_string().contains("not read completely"), "{error}");
    incomplete.store(false, Ordering::Release);

    trio.write_in_a_transaction().await;
    let merged = trio.merge(0, &merge).await;
    assert_eq!(merged.outputs.len(), 0, "a snapshot beside the files");
    let before = trio.files().await;
    refused(&trio.commit(&merged).await);
    assert_eq!(trio.files().await, before, "nothing was committed");
    trio.assert_rows().await;
}

/// The writer runs one merge at a time beside those of other instances.
#[tokio::test(flavor = "multi_thread")]
async fn the_writer_runs_one_merge_beside_others() {
    let trio = Trio::with_batches("small_files_writer_once", 16).await;
    let _theirs = trio.hand_out_four().await.expect("a merge is due");
    let table = &trio.writer.table;
    let second = Arc::new(parking_lot::Mutex::new(None));
    *table.test_subset_rewrite_pre_scan_hook.lock() = Some(Box::new({
        let table = Arc::clone(table);
        let second = Arc::clone(&second);
        move || {
            Box::pin(async move {
                let pass = table.merge_small_files_beside_others().await;
                *second.lock() = Some(pass.expect("a pass"));
            })
        }
    }));
    recorded_compactions::take(trio.name);
    let first = table.merge_small_files_beside_others().await;
    assert_eq!(first.expect("a pass"), Some(true));
    assert_eq!(*second.lock(), Some(Some(false)), "one runs");
    assert_eq!(
        recorded_compactions::take(trio.name),
        [
            (
                CompactionKind::SubsetCurrent,
                CompactionOutcome::DeclinedLockBusy
            ),
            (CompactionKind::SubsetCurrent, CompactionOutcome::Committed)
        ],
        "the second finds the first running, not a lack of files"
    );
    trio.assert_rows().await;
}
