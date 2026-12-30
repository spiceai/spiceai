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

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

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
        Self::compacting_every(name, batches, 600_000).await
    }

    /// `interval_ms` is the periodic compactor's, 0 for none.
    async fn compacting_every(name: &'static str, batches: i64, interval_ms: u64) -> Self {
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
                    compaction_background_interval_ms: interval_ms,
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
                .all(|id| handed_out.writer_merges.contains(id))
        );
        handed_out.assigned.insert(
            merged.id.clone(),
            Assigned {
                claim: None,
                input_ids,
                cutoff,
                expires_at: Instant::now(),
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
        assert_eq!(handed_out.expire(Instant::now()), 0);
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

/// Starts a reload of the writer's table while its lease is late, and returns
/// once the reload has read the list of deletes, with the lease renewed. The
/// reload goes on when the sender is used or dropped.
async fn paused_reload(
    table: &Arc<CayenneTableProvider>,
) -> (
    tokio::task::JoinHandle<Result<u64>>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (reach, reached) = tokio::sync::oneshot::channel::<()>();
    let (resume, resumed) = tokio::sync::oneshot::channel::<()>();
    crate::provider::table::TEST_POST_DELETION_ROWS_READ_HOOKS
        .lock()
        .insert(
            table.table_id().to_string(),
            Box::new(move || {
                Box::pin(async move {
                    let _ = reach.send(());
                    let _ = resumed.await;
                })
            }),
        );
    table.table_writes.hold_until_boot_ns(0);
    let reload = tokio::spawn({
        let table = Arc::clone(table);
        async move { table.follow_committed_revision().await }
    });
    tokio::time::timeout(Duration::from_secs(30), reached)
        .await
        .expect("the reload starts in time")
        .expect("the reload reads the list of deletes");
    table.table_writes.hold_until_boot_ns(u64::MAX);
    (reload, resume)
}

/// A reload that read the table before a returned merge committed does not
/// publish what it read over the merge, whose inputs' files get deleted.
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_that_commits_during_a_reload_stays_published() {
    let pair = Pair::with_batches("handed_out_reload", 9).await;
    let merge = pair.hand_out().await;
    let merged = pair.merge(&merge).await;
    // Another commit during the reload would have it start over by itself.
    pair.drain_writes_maintenance().await;
    let table = &pair.writer.table;
    let (reload, resume) = paused_reload(table).await;
    let outcome = tokio::time::timeout(Duration::from_secs(30), pair.commit(&merged))
        .await
        .expect("the commit does not wait for the reload");
    assert_eq!(outcome, MergeCommitOutcome::Committed);
    let _ = resume.send(());
    reload.await.expect("join").expect("the reload ends");
    let committed = table
        .catalog
        .get_all_snapshot_sequences(table.table_id())
        .await
        .expect("the committed snapshots");
    assert_eq!(**table.protected_snapshots.load(), committed);
    table.reclaim_retired_snapshots_now().await;
    pair.assert_rows().await;
}

/// After a reload that was cut short the table may hold its state in part, so
/// a returned merge does not commit, as a merge of the writer's own.
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_returned_after_a_cancelled_reload_does_not_commit() {
    let pair = Pair::with_batches("handed_out_cancelled_reload", 9).await;
    let merge = pair.hand_out().await;
    let merged = pair.merge(&merge).await;
    // A compaction pass still owed would complete the reload.
    pair.drain_writes_maintenance().await;
    let table = &pair.writer.table;
    let (reload, _resume) = paused_reload(table).await;
    reload.abort();
    assert!(
        reload
            .await
            .expect_err("the reload is cancelled")
            .is_cancelled()
    );
    assert!(table.reload_incomplete(), "a reload was cut short");
    assert_eq!(pair.commit(&merged).await, MergeCommitOutcome::Overtaken);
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
