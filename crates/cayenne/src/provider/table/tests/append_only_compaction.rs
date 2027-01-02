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

//! Small-file compaction of a table with no primary key while it holds no position
//! deletes: the subset rewrite encodes without holding writers off, and its commit
//! reconciles the snapshot it read with every write that landed meanwhile
//! (`hold_writers_and_carry_appends`).

use super::*;
use std::collections::BTreeSet;
use std::sync::atomic::AtomicBool;

use crate::provider::partition_key::PartitionKeyField;
use arrow::array::{StringArray, TimestampNanosecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};

#[cfg(unix)]
mod merge_cpu;

/// `id` first, as [`scan_sorted_ids`] reads column 0.
fn id_value_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Utf8, false),
    ]))
}

/// Rows `start..start + n`, padded so each append is a file of some size.
fn id_value_rows(schema: &SchemaRef, start: i64, n: i64) -> RecordBatch {
    let ids: Vec<i64> = (start..start + n).collect();
    let values: Vec<String> = ids.iter().map(|i| format!("v_{i:0400}")).collect();
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(values)),
        ],
    )
    .expect("batch")
}

/// Inlining off, so each append settles as its own file, and no background pass.
fn one_file_per_append() -> VortexConfig {
    VortexConfig {
        inline_max_rows: 0,
        inline_max_bytes: 0,
        inline_max_buffer_bytes: 0,
        compaction_background_interval_ms: 3_600_000,
        ..VortexConfig::default()
    }
}

/// [`one_file_per_append`] with a four-file trigger and pick, so four tiny files
/// qualify the Small tier by count and three do not.
fn four_file_count_trigger() -> VortexConfig {
    VortexConfig {
        compaction_trigger_files: 4,
        compaction_max_files_per_pick: 4,
        ..one_file_per_append()
    }
}

/// The ids the table holds once reopened from its catalog, as after a restart.
async fn ids_after_reopen(provider: &CayenneTableProvider, name: &str) -> Vec<i64> {
    let ctx = SessionContext::new();
    let reopened =
        CayenneTableProviderBuilder::new(Arc::clone(provider.catalog()), ctx.runtime_env())
            .open(name)
            .await
            .expect("reopen the table from its catalog");
    scan_sorted_ids(&reopened).await
}

/// What a pass samples before it lists the current snapshot, and the listing.
struct Listed {
    snapshot_id: String,
    generation: u64,
    credits: usize,
    files: Vec<(String, u64)>,
}

async fn list_current(provider: &CayenneTableProvider) -> Listed {
    let snapshot_id = provider.get_current_snapshot_id();
    let generation = provider.current_dir_generation.load(Ordering::Relaxed);
    let credits = provider
        .new_files_since_last_compaction
        .load(Ordering::Acquire);
    let files = provider
        .list_snapshot_files_with_sizes(&snapshot_id)
        .await
        .expect("listed current snapshot files");
    Listed {
        snapshot_id,
        generation,
        credits,
        files,
    }
}

/// Every file of the listing, as the picker's candidate.
fn whole_set(files: &[(String, u64)]) -> CompactionCandidate<&str> {
    CompactionCandidate {
        tier: crate::provider::compaction::Tier::Small,
        paths: files.iter().map(|(path, _)| path.as_str()).collect(),
        total_bytes: files.iter().map(|(_, size)| *size).sum(),
    }
}

/// An append that lands after a PK-less table's subset pass listed its files only adds
/// files to the source snapshot, so the pass carries them into its snapshot instead of
/// aborting: it commits, and every row — the appended ones included — stays visible,
/// now and after a reopen. Under steady ingest an aborting pass would never commit, and
/// the table's small files would pile up.
#[tokio::test]
async fn pk_less_subset_rewrite_carries_an_append_that_raced_it() {
    const NAME: &str = "pk_less_subset_carry";
    let schema = id_value_schema();
    let ctx = SessionContext::new();
    let (provider, _temp_dir) = create_cayenne_table_with_config(
        NAME,
        Arc::clone(&schema),
        one_file_per_append(),
        Vec::new(),
        ctx.runtime_env(),
    )
    .await;
    for i in 0..4 {
        insert_batch(&provider, id_value_rows(&schema, i * 50, 50)).await;
    }
    let listed = list_current(&provider).await;
    assert_eq!(listed.files.len(), 4, "fixture: one file per append");
    let candidate = subset_candidate_of_first_two(&listed.files);
    assert!(provider.can_subset_rewrite_current_small_files(&candidate, &listed.files));

    // Lands after the listing the pass picked from, as an append during its encode does.
    insert_batch(&provider, id_value_rows(&schema, 1_000, 50)).await;
    assert_ne!(
        provider.current_dir_generation.load(Ordering::Relaxed),
        listed.generation,
        "precondition: the append published into the snapshot the pass is rewriting"
    );

    assert!(
        provider
            .rewrite_current_snapshot_small_file_subset(
                &candidate,
                &listed.files,
                &listed.snapshot_id,
                listed.generation,
                listed.credits,
            )
            .await
            .expect("the subset rewrite runs"),
        "the pass carries the append instead of aborting"
    );
    assert_ne!(
        provider.get_current_snapshot_id(),
        listed.snapshot_id,
        "the pass published a new snapshot"
    );
    let expected: Vec<i64> = (0..200).chain(1_000..1_050).collect();
    assert_eq!(
        scan_sorted_ids(&provider).await,
        expected,
        "every row, the raced append's included, stays visible"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        expected,
        "after a restart the table holds the same rows"
    );
}

/// Runs `change` during the next subset rewrite's encode, after it wrote its files
/// and before it holds writers off.
fn during_the_next_encode<F>(provider: &CayenneTableProvider, change: F)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || Box::pin(change)));
}

/// Runs a subset rewrite of `candidate` over `listed`, as a pass does.
async fn rewrite_subset(
    provider: &CayenneTableProvider,
    candidate: &CompactionCandidate<&str>,
    listed: &Listed,
) -> bool {
    provider
        .rewrite_current_snapshot_small_file_subset(
            candidate,
            &listed.files,
            &listed.snapshot_id,
            listed.generation,
            listed.credits,
        )
        .await
        .expect("the subset rewrite runs")
}

/// Sets `value` to `updated` on the rows whose id is in `first..end`: on a table
/// with no primary key, a position delete of each row and an append of its update.
async fn update_ids(provider: &CayenneTableProvider, ctx: &SessionContext, first: i64, end: i64) {
    use datafusion_expr::{col, lit};
    let plan = provider
        .update(
            &ctx.state(),
            vec![("value".to_string(), lit("updated"))],
            vec![col("id").gt_eq(lit(first)).and(col("id").lt(lit(end)))],
        )
        .await
        .expect("update plan");
    datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("update executed");
}

/// The ids of the rows whose value is `updated`.
async fn updated_ids(provider: &CayenneTableProvider) -> Vec<i64> {
    use arrow::array::AsArray;
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(provider.clone_for_write()))
        .expect("register the table");
    let batches = ctx
        .sql("SELECT id FROM t WHERE value = 'updated' ORDER BY id")
        .await
        .expect("plan the query")
        .collect()
        .await
        .expect("run the query");
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .values()
                .to_vec()
        })
        .collect()
}

async fn reopen(provider: &CayenneTableProvider, name: &str) -> CayenneTableProvider {
    let ctx = SessionContext::new();
    CayenneTableProviderBuilder::new(Arc::clone(provider.catalog()), ctx.runtime_env())
        .open(name)
        .await
        .expect("reopen the table from its catalog")
}

/// `files` in the order they were written: each append's files are named from a
/// `UUIDv7`, which sorts by time.
fn oldest_first(files: &[(String, u64)]) -> Vec<(String, u64)> {
    let mut sorted = files.to_vec();
    sorted.sort_by(|(left, _), (right, _)| file_name_of(left).cmp(file_name_of(right)));
    sorted
}

fn position_vectors(provider: &CayenneTableProvider) -> usize {
    provider
        .pk_deletion_strategy()
        .position_cache()
        .load()
        .len()
}

/// A delete that lands during a PK-less table's subset rewrite on a file the pass
/// does not merge stays with that file: the pass commits, carrying the file and its
/// position delete into the new snapshot, linked into its folder here, and the
/// deleted rows stay hidden, now and after a reopen.
#[tokio::test]
async fn pk_less_subset_rewrite_commits_past_a_delete_of_a_file_it_did_not_pick() {
    const NAME: &str = "pk_less_subset_other_file_delete";
    let (provider, _temp_dir, ctx) = four_files(NAME).await;
    let listed = list_current(&provider).await;
    let oldest = oldest_first(&listed.files);
    // The two oldest files, ids 0 to 99.
    let candidate = subset_candidate_of_first_two(&oldest);
    let racer = provider.clone_for_write();
    during_the_next_encode(&provider, async move {
        delete_ids(&racer, &ctx, 160, 170).await;
    });

    assert!(
        rewrite_subset(&provider, &candidate, &listed).await,
        "the pass commits: the delete names a file it carries"
    );
    assert!(
        provider.test_pre_rewrite_commit_hook.lock().is_none(),
        "the delete ran inside the pass"
    );
    assert_ne!(provider.get_current_snapshot_id(), listed.snapshot_id);
    let rows = live_ids(&[0..160, 170..200]);
    assert_eq!(
        (
            scan_sorted_ids(&provider).await,
            position_vectors(&provider)
        ),
        (rows.clone(), 1),
        "the delete stays with the file it named"
    );
    let reopened = reopen(&provider, NAME).await;
    assert_eq!(
        (
            scan_sorted_ids(&reopened).await,
            position_vectors(&reopened)
        ),
        (rows, 1),
        "and so does its catalog row, after a restart"
    );
}

/// An update is a position delete and an append on a PK-less table. One that lands
/// during the subset rewrite on a file the pass carries lets it commit; one on a file
/// it merges aborts it, with nothing that closes the subset rewrite, and the next
/// pass commits. Every update stays, now and after a reopen.
#[tokio::test]
async fn pk_less_subset_rewrite_commits_past_an_update_of_another_file_and_retries_one_of_its_own()
{
    const NAME: &str = "pk_less_subset_update";
    let (provider, _temp_dir, ctx) = four_files(NAME).await;
    let listed = list_current(&provider).await;
    let oldest = oldest_first(&listed.files);
    // The two oldest files, ids 0 to 99.
    let candidate = subset_candidate_of_first_two(&oldest);
    let (racer, racer_ctx) = (provider.clone_for_write(), ctx.clone());
    during_the_next_encode(&provider, async move {
        update_ids(&racer, &racer_ctx, 160, 165).await;
    });
    assert!(
        rewrite_subset(&provider, &candidate, &listed).await,
        "an update of a file the pass carries lets it commit"
    );
    assert_eq!(
        updated_ids(&provider).await,
        (160..165).collect::<Vec<i64>>()
    );

    // Every file, the one the first pass wrote with ids 0 to 99 among them.
    let listed = list_current(&provider).await;
    let candidate = whole_set(&listed.files);
    assert!(provider.can_subset_rewrite_current_small_files(&candidate, &listed.files));
    let (racer, racer_ctx) = (provider.clone_for_write(), ctx.clone());
    during_the_next_encode(&provider, async move {
        update_ids(&racer, &racer_ctx, 0, 5).await;
    });
    assert!(
        !rewrite_subset(&provider, &candidate, &listed).await,
        "an update of a file the pass merges aborts it"
    );
    let listed = list_current(&provider).await;
    let candidate = whole_set(&listed.files);
    assert!(
        provider.can_subset_rewrite_current_small_files(&candidate, &listed.files),
        "nothing closes the subset rewrite after a pass lost to a delete"
    );
    assert!(
        rewrite_subset(&provider, &candidate, &listed).await,
        "the next pass commits"
    );

    let updated = live_ids(&[0..5, 160..165]);
    let ids: Vec<i64> = (0..200).collect();
    assert_eq!(
        (
            scan_sorted_ids(&provider).await,
            updated_ids(&provider).await
        ),
        (ids.clone(), updated.clone())
    );
    let reopened = reopen(&provider, NAME).await;
    assert_eq!(
        (
            scan_sorted_ids(&reopened).await,
            updated_ids(&reopened).await
        ),
        (ids, updated),
        "a restart reads the same rows and updates"
    );
}

/// A delete row of a file the snapshot does not hold, such as a cold-tier file, is
/// neither merged nor carried: the subset commit leaves it as it is, and pass after
/// pass commits.
#[tokio::test]
async fn pk_less_subset_rewrite_keeps_a_delete_of_a_file_the_snapshot_lacks() {
    const NAME: &str = "pk_less_subset_foreign_delete";
    let schema = id_value_schema();
    let (provider, _temp_dir, _ctx) = four_files_and_a_delete(NAME).await;
    let table_id = provider.table_metadata.table_id.clone();
    let recorded = provider
        .catalog
        .get_table_delete_files(&table_id)
        .await
        .expect("delete files listed");
    let [delete] = recorded.as_slice() else {
        panic!("fixture: one delete recorded: {recorded:?}");
    };
    let deleted_file = file_name_of(
        delete
            .source_data_file_path
            .as_deref()
            .expect("fixture: a position delete names its file"),
    )
    .to_string();
    assert!(
        !delete.path_is_relative,
        "fixture: the vector file's path is absolute: {delete:?}"
    );
    let copy = format!("{}.foreign.arrow", delete.path);
    std::fs::copy(&delete.path, &copy).expect("copy the vector file");
    provider
        .catalog
        .add_delete_file(crate::metadata::DeleteFile {
            delete_file_id: uuid::Uuid::now_v7().to_string(),
            source_data_file_path: Some("not-a-current-file.vortex".to_string()),
            path: copy,
            ..delete.clone()
        })
        .await
        .expect("record a delete of a file the snapshot lacks");
    let foreign_kept = || async {
        provider
            .catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("delete files listed")
            .iter()
            .any(|row| row.source_data_file_path.as_deref() == Some("not-a-current-file.vortex"))
    };

    let mut next_id = 200;
    for pass in 0..2 {
        if pass > 0 {
            for _ in 0..2 {
                insert_batch(&provider, id_value_rows(&schema, next_id, 50)).await;
                next_id += 50;
            }
        }
        let listed = list_current(&provider).await;
        let others: Vec<(String, u64)> = listed
            .files
            .iter()
            .filter(|(path, _)| file_name_of(path) != deleted_file)
            .cloned()
            .collect();
        let candidate = whole_set(&others);
        assert!(provider.can_subset_rewrite_current_small_files(&candidate, &listed.files));
        assert!(
            rewrite_subset(&provider, &candidate, &listed).await,
            "pass {pass} commits, carrying the file its delete names"
        );
        assert!(foreign_kept().await, "pass {pass} keeps the other row");
    }
    let rows: Vec<i64> = (10..next_id).collect();
    assert_eq!(scan_sorted_ids(&provider).await, rows);
    assert_eq!(ids_after_reopen(&provider, NAME).await, rows);
}

/// Five files of 50 rows each, one per append, with no write starting a pass, and a
/// delete of rows in each of the first two.
async fn five_files_two_deleted_from(
    name: &str,
    config: VortexConfig,
) -> (CayenneTableProvider, tempfile::TempDir) {
    let schema = id_value_schema();
    let ctx = SessionContext::new();
    let (provider, temp_dir) = create_cayenne_table_with_config(
        name,
        Arc::clone(&schema),
        config,
        Vec::new(),
        ctx.runtime_env(),
    )
    .await;
    provider
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
    for i in 0..5 {
        insert_batch(&provider, id_value_rows(&schema, i * 50, 50)).await;
    }
    delete_ids(&provider, &ctx, 0, 5).await;
    delete_ids(&provider, &ctx, 50, 55).await;
    wait_out_maintenance(&provider).await;
    (provider, temp_dir)
}

/// Waits out the writes' maintenance: it rebuilds manifests under the compaction lock,
/// and a rebuild that found the lock held retries later. Either would turn away a pass
/// the test runs.
async fn wait_out_maintenance(provider: &CayenneTableProvider) {
    provider
        .flush_pending_maintenance()
        .await
        .expect("the writes' maintenance runs");
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while provider
        .manifest_rebuild_retry_scheduled
        .load(Ordering::Acquire)
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the manifest rebuild retry ends"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn run_small_file_pass(provider: &CayenneTableProvider) -> bool {
    provider
        .compact_current_snapshot_small_files()
        .await
        .expect("the pass runs")
}

/// Retention changes the same file during two consecutive encodes. The second pass
/// must still be able to merge the other four files and carry the new deletes.
#[tokio::test]
async fn repeated_deletes_on_one_file_leave_the_other_files_free_to_merge() {
    const NAME: &str = "repeated_deletes_during_subset_encode";
    let (provider, _temp_dir) = five_files_two_deleted_from(NAME, four_file_count_trigger()).await;
    for first in [5, 10] {
        let racer = provider.clone_for_write();
        during_the_next_encode(&provider, async move {
            delete_ids(&racer, &SessionContext::new(), first, first + 5).await;
        });
        let merged = run_small_file_pass(&provider).await;
        assert!(provider.test_pre_rewrite_commit_hook.lock().is_none());
        assert_eq!(merged, first == 10, "only the first pass loses to a delete");
        wait_out_maintenance(&provider).await;
    }
    assert!(list_current(&provider).await.files.len() < 5);
    assert_eq!(
        position_vectors(&provider),
        1,
        "only the raced file remains"
    );
    let expected = live_ids(&[15..50, 55..250]);
    assert_eq!(scan_sorted_ids(&provider).await, expected);
    assert_eq!(ids_after_reopen(&provider, NAME).await, expected);
}

/// Three untouched files fall short of the four-file trigger. A collision must
/// not defer the next pass on a table with no periodic compactor.
#[tokio::test]
async fn a_pick_that_needs_the_files_with_racing_deletes_still_merges_them() {
    const NAME: &str = "retry_needs_deleted_files";
    let (provider, _temp_dir) = five_files_two_deleted_from(NAME, four_file_count_trigger()).await;
    let racer = provider.clone_for_write();
    during_the_next_encode(&provider, async move {
        let ctx = SessionContext::new();
        delete_ids(&racer, &ctx, 5, 10).await;
        delete_ids(&racer, &ctx, 55, 60).await;
    });
    assert!(!run_small_file_pass(&provider).await);
    assert!(provider.test_pre_rewrite_commit_hook.lock().is_none());
    wait_out_maintenance(&provider).await;
    assert!(run_small_file_pass(&provider.clone_for_write()).await);
    assert_eq!(position_vectors(&provider), 0);
    let expected = live_ids(&[10..50, 60..250]);
    assert_eq!(scan_sorted_ids(&provider).await, expected);
    assert_eq!(ids_after_reopen(&provider, NAME).await, expected);
}

#[tokio::test]
async fn a_table_without_a_periodic_compactor_retires_position_deletes_on_the_first_pass() {
    const NAME: &str = "no_periodic_compactor_retires_deletes";
    let (provider, _temp_dir) = five_files_two_deleted_from(NAME, four_file_count_trigger()).await;
    assert!(!provider.has_background_compactor());
    assert!(
        run_small_file_pass(&provider).await,
        "the first pass merges"
    );
    assert!(list_current(&provider).await.files.len() < 5);
    assert_eq!(position_vectors(&provider), 0, "every delete retired");
    assert_eq!(
        scan_sorted_ids(&provider).await,
        live_ids(&[5..50, 55..250])
    );
}

/// Four files of 50 rows each (ids 0 to 199, one file per append), and a delete of
/// ids below 10, in the first file.
async fn four_files_and_a_delete(
    name: &str,
) -> (CayenneTableProvider, tempfile::TempDir, SessionContext) {
    let (provider, temp_dir, ctx) = four_files(name).await;
    delete_ids(&provider, &ctx, 0, 10).await;
    (provider, temp_dir, ctx)
}

/// Four files of 50 rows each: ids 0 to 199, one file per append.
async fn four_files(name: &str) -> (CayenneTableProvider, tempfile::TempDir, SessionContext) {
    let schema = id_value_schema();
    let ctx = SessionContext::new();
    let (provider, temp_dir) = create_cayenne_table_with_config(
        name,
        Arc::clone(&schema),
        one_file_per_append(),
        Vec::new(),
        ctx.runtime_env(),
    )
    .await;
    for i in 0..4 {
        insert_batch(&provider, id_value_rows(&schema, i * 50, 50)).await;
    }
    (provider, temp_dir, ctx)
}

/// Delete the rows whose id is in `first..end`.
async fn delete_ids(provider: &CayenneTableProvider, ctx: &SessionContext, first: i64, end: i64) {
    use datafusion_expr::{col, lit};
    let plan = provider
        .delete_from(
            &ctx.state(),
            vec![col("id").gt_eq(lit(first)).and(col("id").lt(lit(end)))],
        )
        .await
        .expect("filtered delete plan");
    datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("filtered delete executed");
}

fn live_ids(ranges: &[std::ops::Range<i64>]) -> Vec<i64> {
    ranges.iter().cloned().flatten().collect()
}

/// A PK-less table's subset rewrite keeps the delete-file rows of the files it
/// carries, which the vectors in memory must hold: a row they lack is a delete scans
/// miss. Here a delete committed but its vector never reached memory, so the pick
/// leaves out the file it names.
/// The pass aborts, reloads the table's deletes, which hides the deleted rows, and
/// fails with the divergence, so the post-write warning reports it; the next pick
/// takes in the file and retires the delete.
#[tokio::test]
async fn pk_less_subset_rewrite_reloads_a_delete_of_a_file_it_did_not_pick() {
    const NAME: &str = "pk_less_subset_unread_delete";
    let (provider, _temp_dir, ctx) = four_files_and_a_delete(NAME).await;
    let cache = provider.pk_deletion_strategy().position_cache();
    let before = cache.load_full();
    delete_ids(&provider, &ctx, 150, 155).await;
    let unseen = cache
        .load()
        .keys()
        .find(|location| !before.contains_key(*location))
        .cloned()
        .expect("fixture: the delete names a file no earlier delete did");
    cache.store(before);
    assert_eq!(
        scan_sorted_ids(&provider).await,
        (10..200).collect::<Vec<i64>>(),
        "fixture: the delete's vector is not in memory"
    );

    let listed = list_current(&provider).await;
    let others: Vec<(String, u64)> = listed
        .files
        .iter()
        .filter(|(path, _)| file_name_of(path) != file_name_of(&unseen))
        .cloned()
        .collect();
    let candidate = provider.with_position_deleted_files(whole_set(&others), &listed.files);
    assert!(
        !candidate
            .paths
            .iter()
            .any(|path| file_name_of(path) == file_name_of(&unseen)),
        "fixture: the pick leaves out the file the unseen delete names"
    );
    let error = provider
        .rewrite_current_snapshot_small_file_subset(
            &candidate,
            &listed.files,
            &listed.snapshot_id,
            listed.generation,
            listed.credits,
        )
        .await
        .expect_err("the pass fails: the catalog holds a delete memory lacks");
    assert!(
        error.to_string().contains("differed from its catalog"),
        "the pass reports the divergence it healed: {error}"
    );
    assert_eq!(provider.get_current_snapshot_id(), listed.snapshot_id);
    let rows = live_ids(&[10..150, 155..200]);
    assert_eq!(
        scan_sorted_ids(&provider).await,
        rows,
        "the reload hides the deleted rows"
    );

    let candidate = provider.with_position_deleted_files(whole_set(&others), &listed.files);
    assert!(
        candidate
            .paths
            .iter()
            .any(|path| file_name_of(path) == file_name_of(&unseen)),
        "the next pick takes in the file the delete names"
    );
    assert!(
        provider
            .rewrite_current_snapshot_small_file_subset(
                &candidate,
                &listed.files,
                &listed.snapshot_id,
                listed.generation,
                listed.credits,
            )
            .await
            .expect("the subset rewrite runs"),
        "the next pass commits"
    );
    assert!(
        provider
            .pk_deletion_strategy()
            .position_cache()
            .load()
            .is_empty(),
        "it retires both deletes"
    );
    assert_eq!(scan_sorted_ids(&provider).await, rows);
    assert_eq!(ids_after_reopen(&provider, NAME).await, rows);
}

/// As in [`pk_less_subset_rewrite_reloads_a_delete_of_a_file_it_did_not_pick`], a
/// delete committed but its vector never reached memory, and a pass finds the
/// divergence; here the reload of the table's deletes fails. Memory still lacks the
/// delete, and a later delete of the same file would write that file's vector from
/// memory, replacing the committed one, so the deleted rows would return. The table
/// refuses work until it is reloaded instead, and its catalog keeps every delete.
#[tokio::test]
async fn a_divergence_whose_reload_fails_leaves_the_table_refusing_work() {
    const NAME: &str = "pk_less_subset_divergence_reload_fails";
    let (provider, _temp_dir, ctx) = four_files_and_a_delete(NAME).await;
    let cache = provider.pk_deletion_strategy().position_cache();
    let before = cache.load_full();
    delete_ids(&provider, &ctx, 150, 155).await;
    let unseen = cache
        .load()
        .keys()
        .find(|location| !before.contains_key(*location))
        .cloned()
        .expect("fixture: the delete names a file no earlier delete did");
    cache.store(before);
    let listed = list_current(&provider).await;
    let others: Vec<(String, u64)> = listed
        .files
        .iter()
        .filter(|(path, _)| file_name_of(path) != file_name_of(&unseen))
        .cloned()
        .collect();
    let candidate = provider.with_position_deleted_files(whole_set(&others), &listed.files);
    provider
        .test_fail_deletion_cache_refresh
        .store(true, Ordering::Release);
    let error = provider
        .rewrite_current_snapshot_small_file_subset(
            &candidate,
            &listed.files,
            &listed.snapshot_id,
            listed.generation,
            listed.credits,
        )
        .await
        .expect_err("the pass fails: the reload fails");
    provider
        .test_fail_deletion_cache_refresh
        .store(false, Ordering::Release);
    assert_eq!(provider.get_current_snapshot_id(), listed.snapshot_id);

    // A later delete of the same file is refused, or keeps the committed delete.
    let later = match provider
        .delete_from(
            &ctx.state(),
            vec![
                datafusion_expr::col("id")
                    .gt_eq(datafusion_expr::lit(155_i64))
                    .and(datafusion_expr::col("id").lt(datafusion_expr::lit(160_i64))),
            ],
        )
        .await
    {
        Ok(plan) => datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .map(|_| ()),
        Err(error) => Err(error),
    };
    let reopened = ids_after_reopen(&provider, NAME).await;
    assert!(
        !reopened.iter().any(|id| (150..155).contains(id)),
        "the catalog keeps the delete of ids 150 to 154 (the later delete: {later:?}): {reopened:?}"
    );
    assert!(
        provider.refuses_work_until_reload(),
        "the table refuses work until it is reloaded: {error}"
    );
}

/// A table's first delete committed, but its vector never reached memory, which
/// holds no delete. A subset rewrite of the file it names would replace that file
/// with the deleted rows live and leave the row naming a file the snapshot lacks, so
/// the pass aborts, reloads the table's deletes and fails with the divergence, and
/// the next pass retires it.
#[tokio::test]
async fn pk_less_subset_rewrite_reloads_an_unseen_first_delete() {
    const NAME: &str = "pk_less_subset_unseen_first_delete";
    let (provider, _temp_dir, ctx) = four_files(NAME).await;
    let cache = provider.pk_deletion_strategy().position_cache();
    let before = cache.load_full();
    assert!(before.is_empty(), "fixture: the table holds no delete");
    delete_ids(&provider, &ctx, 150, 155).await;
    cache.store(before);
    assert_eq!(
        scan_sorted_ids(&provider).await,
        (0..200).collect::<Vec<i64>>(),
        "fixture: the delete's vector is not in memory"
    );

    let listed = list_current(&provider).await;
    let candidate = whole_set(&listed.files);
    let error = provider
        .rewrite_current_snapshot_small_file_subset(
            &candidate,
            &listed.files,
            &listed.snapshot_id,
            listed.generation,
            listed.credits,
        )
        .await
        .expect_err("the pass fails: the catalog holds a delete memory lacks");
    assert!(
        error.to_string().contains("differed from its catalog"),
        "the pass reports the divergence it healed: {error}"
    );
    assert_eq!(provider.get_current_snapshot_id(), listed.snapshot_id);
    let rows = live_ids(&[0..150, 155..200]);
    assert_eq!(
        scan_sorted_ids(&provider).await,
        rows,
        "the reload hides the deleted rows"
    );

    let candidate = whole_set(&listed.files);
    assert!(
        provider
            .rewrite_current_snapshot_small_file_subset(
                &candidate,
                &listed.files,
                &listed.snapshot_id,
                listed.generation,
                listed.credits,
            )
            .await
            .expect("the subset rewrite runs"),
        "the next pass commits"
    );
    assert_eq!(scan_sorted_ids(&provider).await, rows);
    assert_eq!(ids_after_reopen(&provider, NAME).await, rows);
}

/// Installs a hook that holds `write_lock` while the pass drains the writes in flight
/// and queues on the lock, then registers another scope's change with its publish
/// held (sealed when `sealed`) and releases the lock: the change is buffered after the
/// pass's drain and before it takes the lock. The held publish lands in the returned
/// slot, to release once the pass ends.
fn buffer_a_change_while_the_pass_queues(
    provider: &CayenneTableProvider,
    sealed: bool,
) -> Arc<ParkingMutex<Option<super::super::HeldPublish>>> {
    const OTHER_SCOPE: u64 = u64::MAX - 1;
    let slot: Arc<ParkingMutex<Option<super::super::HeldPublish>>> = Arc::default();
    let out = Arc::clone(&slot);
    let table = provider.clone_for_write();
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let (locked, is_locked) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                let write = table.write_lock_arc().lock_owned().await;
                let _ = locked.send(());
                tokio::time::sleep(Duration::from_millis(200)).await;
                let held =
                    table.hold_unpublished(OTHER_SCOPE, super::super::UnpublishedKind::Publish);
                if sealed {
                    table.seal_unpublished(OTHER_SCOPE);
                }
                *out.lock() = Some(held);
                drop(write);
            });
            is_locked.await.expect("the hook's task takes the lock");
        })
    }));
    slot
}

/// A change another write buffers with its publish held, while the pass waits for
/// `write_lock`, does not stop the pass: under steady grouped ingest such a change is
/// nearly always pending, and it adds no delete row for the pass to retire.
#[tokio::test]
async fn pk_less_subset_rewrite_commits_past_a_change_buffered_while_it_queued() {
    const NAME: &str = "pk_less_subset_buffered_change";
    let (provider, _temp_dir, _ctx) = four_files_and_a_delete(NAME).await;
    let held = buffer_a_change_while_the_pass_queues(&provider, true);
    let listed = list_current(&provider).await;
    let candidate = whole_set(&listed.files);
    let committed = tokio::time::timeout(
        Duration::from_secs(20),
        provider.rewrite_current_snapshot_small_file_subset(
            &candidate,
            &listed.files,
            &listed.snapshot_id,
            listed.generation,
            listed.credits,
        ),
    )
    .await
    .expect("the pass does not wait out the buffered change")
    .expect("the subset rewrite runs");
    assert!(held.lock().is_some(), "fixture: the change was buffered");
    assert!(committed, "the pass commits while the change is held");
    drop(held.lock().take());
    assert_eq!(
        scan_sorted_ids(&provider).await,
        (10..200).collect::<Vec<i64>>()
    );
}

/// A pass that meets a delete the in-memory vectors lack, while another write's
/// change waits for its record to commit, does not reload the table's deletes: the
/// catalog serves that change before it is durable.
#[tokio::test]
async fn pk_less_subset_rewrite_reloads_nothing_while_a_change_awaits_its_commit() {
    const NAME: &str = "pk_less_subset_change_awaits_commit";
    let (provider, _temp_dir, ctx) = four_files_and_a_delete(NAME).await;
    let cache = provider.pk_deletion_strategy().position_cache();
    let before = cache.load_full();
    delete_ids(&provider, &ctx, 150, 155).await;
    cache.store(Arc::clone(&before));
    let held = buffer_a_change_while_the_pass_queues(&provider, false);

    let listed = list_current(&provider).await;
    let candidate = whole_set(&listed.files);
    assert!(
        !provider
            .rewrite_current_snapshot_small_file_subset(
                &candidate,
                &listed.files,
                &listed.snapshot_id,
                listed.generation,
                listed.credits,
            )
            .await
            .expect("the subset rewrite runs"),
        "the pass aborts"
    );
    assert!(held.lock().is_some(), "fixture: the change was buffered");
    assert!(
        Arc::ptr_eq(&cache.load_full(), &before),
        "the deletes in memory are unchanged"
    );
    drop(held.lock().take());
}

/// A pass that meets a delete the in-memory vectors lack, while another write's
/// sealed change waits for its publish, which takes `visibility_lock` as a grouped
/// write's does: the pass releases that lock while it waits, so the change publishes,
/// and the pass reloads the table's deletes, well before the drain timeout, and fails
/// with the divergence, which the sealed change did not account for.
#[tokio::test]
async fn pk_less_subset_rewrite_reloads_once_a_sealed_change_publishes() {
    const NAME: &str = "pk_less_subset_sealed_change";
    const OTHER_SCOPE: u64 = u64::MAX - 1;
    let (provider, _temp_dir, ctx) = four_files_and_a_delete(NAME).await;
    let cache = provider.pk_deletion_strategy().position_cache();
    let before = cache.load_full();
    delete_ids(&provider, &ctx, 150, 155).await;
    cache.store(Arc::clone(&before));

    let table = provider.clone_for_write();
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let (locked, is_locked) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                let write = table.write_lock_arc().lock_owned().await;
                let _ = locked.send(());
                tokio::time::sleep(Duration::from_millis(200)).await;
                let held =
                    table.hold_unpublished(OTHER_SCOPE, super::super::UnpublishedKind::Publish);
                table.seal_unpublished(OTHER_SCOPE);
                let (write_lock, visibility_lock) =
                    (table.write_lock_arc(), table.visibility_lock_arc());
                let visibility = visibility_lock.lock().await;
                drop(write);
                // The pass keeps `write_lock` to its end, and stands in line for
                // `visibility_lock` right after it takes it.
                loop {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    if write_lock.try_lock().is_err() {
                        break;
                    }
                }
                drop(visibility);
                // Next in line: the change publishes once the pass lets the lock go.
                let _publishing = visibility_lock.lock().await;
                held.release();
            });
            is_locked.await.expect("the hook's task takes the lock");
        })
    }));

    let listed = list_current(&provider).await;
    let candidate = whole_set(&listed.files);
    let error = tokio::time::timeout(
        Duration::from_secs(10),
        provider.rewrite_current_snapshot_small_file_subset(
            &candidate,
            &listed.files,
            &listed.snapshot_id,
            listed.generation,
            listed.credits,
        ),
    )
    .await
    .expect("the pass does not hold the lock the change publishes under")
    .expect_err("the pass fails with the divergence it healed");
    assert!(
        error.to_string().contains("differed from its catalog"),
        "the pass reports the divergence it healed: {error}"
    );
    assert!(
        !Arc::ptr_eq(&cache.load_full(), &before),
        "the pass reloads the table's deletes"
    );
    assert_eq!(
        scan_sorted_ids(&provider).await,
        live_ids(&[10..150, 155..200]),
        "the reload hides the deleted rows"
    );
}

/// A pass that meets a delete the in-memory vectors lack, while an earlier write's
/// outcome is unknown, neither commits nor reloads the table's deletes: until the
/// table reloads, the catalog may hold a change no reader should see yet.
#[tokio::test]
async fn pk_less_subset_rewrite_reloads_nothing_while_an_outcome_is_unknown() {
    const NAME: &str = "pk_less_subset_outcome_unknown";
    let (provider, _temp_dir, ctx) = four_files_and_a_delete(NAME).await;
    let cache = provider.pk_deletion_strategy().position_cache();
    let before = cache.load_full();
    delete_ids(&provider, &ctx, 150, 155).await;
    cache.store(Arc::clone(&before));
    provider.mark_publication_outcome_unknown();

    let listed = list_current(&provider).await;
    let candidate = whole_set(&listed.files);
    assert!(
        !provider
            .rewrite_current_snapshot_small_file_subset(
                &candidate,
                &listed.files,
                &listed.snapshot_id,
                listed.generation,
                listed.credits,
            )
            .await
            .expect("the subset rewrite runs"),
        "the pass aborts"
    );
    assert_eq!(provider.get_current_snapshot_id(), listed.snapshot_id);
    assert!(
        Arc::ptr_eq(&cache.load_full(), &before),
        "the deletes in memory are unchanged"
    );
}

/// A picked file whose vector in memory holds fewer positions than its recorded
/// delete: a later delete of the same file committed, but memory kept the earlier
/// vector. The subset rewrite would clear the newer delete without applying it, so
/// it aborts, reloads the table's deletes and fails with the divergence, and the next
/// pass retires it.
#[tokio::test]
async fn pk_less_subset_rewrite_reloads_a_vector_memory_holds_short() {
    const NAME: &str = "pk_less_subset_short_vector";
    let (provider, _temp_dir, ctx) = four_files_and_a_delete(NAME).await;
    let cache = provider.pk_deletion_strategy().position_cache();
    let before = cache.load_full();
    delete_ids(&provider, &ctx, 20, 25).await;
    assert_eq!(
        cache.load().len(),
        before.len(),
        "fixture: the second delete names the same file as the first"
    );
    cache.store(before);
    assert_eq!(
        scan_sorted_ids(&provider).await,
        (10..200).collect::<Vec<i64>>(),
        "fixture: memory holds the first delete's vector"
    );

    let listed = list_current(&provider).await;
    let candidate = whole_set(&listed.files);
    let error = provider
        .rewrite_current_snapshot_small_file_subset(
            &candidate,
            &listed.files,
            &listed.snapshot_id,
            listed.generation,
            listed.credits,
        )
        .await
        .expect_err("the pass fails: the scan held a shorter vector than the catalog records");
    assert!(
        error.to_string().contains("differed from its catalog"),
        "the pass reports the divergence it healed: {error}"
    );
    assert_eq!(provider.get_current_snapshot_id(), listed.snapshot_id);
    let rows = live_ids(&[10..20, 25..200]);
    assert_eq!(
        scan_sorted_ids(&provider).await,
        rows,
        "the reload hides the deleted rows"
    );

    assert!(
        provider
            .rewrite_current_snapshot_small_file_subset(
                &candidate,
                &listed.files,
                &listed.snapshot_id,
                listed.generation,
                listed.credits,
            )
            .await
            .expect("the subset rewrite runs"),
        "the next pass commits"
    );
    assert_eq!(scan_sorted_ids(&provider).await, rows);
    assert_eq!(ids_after_reopen(&provider, NAME).await, rows);
}

/// A table with no primary key compacts by the subset rewrite: the pass re-encodes only
/// the picked small files, carries the rest as they are, and keeps every row. Once the
/// table holds a position delete, a pick that leaves out the file it names still takes
/// the subset rewrite and carries the file with its delete; a pick that takes the file
/// in drops the deleted rows from the file it writes and retires the delete. The
/// deleted rows stay deleted throughout, also after a reopen. Regression guard for the
/// PK-less small-file compaction that re-encoded every row of the table, under the
/// write lock, on every pass.
#[tokio::test]
async fn pk_less_table_subset_rewrite_takes_in_the_files_its_position_deletes_name() {
    const NAME: &str = "pk_less_subset";
    let schema = id_value_schema();
    let ctx = SessionContext::new();
    let (provider, _temp_dir) = create_cayenne_table_with_config(
        NAME,
        Arc::clone(&schema),
        one_file_per_append(),
        Vec::new(),
        ctx.runtime_env(),
    )
    .await;
    assert!(
        provider.pk_deletion_strategy().is_position_based(),
        "fixture: a table with no primary key uses position deletes"
    );
    for i in 0..4 {
        insert_batch(&provider, id_value_rows(&schema, i * 50, 50)).await;
    }

    let listed = list_current(&provider).await;
    assert_eq!(listed.files.len(), 4, "fixture: one file per append");
    let candidate = subset_candidate_of_first_two(&listed.files);
    assert!(
        provider.can_subset_rewrite_current_small_files(&candidate, &listed.files),
        "a PK-less table holding no position deletes takes the subset rewrite"
    );
    assert!(
        provider
            .rewrite_current_snapshot_small_file_subset(
                &candidate,
                &listed.files,
                &listed.snapshot_id,
                listed.generation,
                listed.credits,
            )
            .await
            .expect("the subset rewrite runs"),
        "the subset rewrite commits"
    );
    assert_eq!(
        scan_sorted_ids(&provider).await,
        (0..200).collect::<Vec<i64>>(),
        "the subset rewrite keeps every row"
    );
    let after = list_current(&provider).await.files;
    assert_eq!(
        after.len(),
        3,
        "the two picked files merge into one and the other two are carried: {after:?}"
    );

    let delete_plan = provider
        .delete_from(
            &ctx.state(),
            vec![datafusion_expr::col("id").lt(datafusion_expr::lit(10_i64))],
        )
        .await
        .expect("filtered delete plan");
    datafusion::physical_plan::collect(delete_plan, ctx.task_ctx())
        .await
        .expect("filtered delete executed");
    let listed = list_current(&provider).await;
    assert_eq!(listed.files.len(), 3, "the delete adds no data file");
    let named: Vec<String> = provider
        .pk_deletion_strategy()
        .position_cache()
        .load()
        .keys()
        .cloned()
        .collect();
    let deleted_from: Vec<&(String, u64)> = listed
        .files
        .iter()
        .filter(|(path, _)| {
            named
                .iter()
                .any(|location| location.ends_with(path.as_str()))
        })
        .collect();
    assert_eq!(
        deleted_from.len(),
        1,
        "fixture: the delete of ids below 10 names one file: {named:?}"
    );
    let others: Vec<&str> = listed
        .files
        .iter()
        .map(|(path, _)| path.as_str())
        .filter(|path| *path != deleted_from[0].0)
        .collect();
    let without = CompactionCandidate {
        tier: crate::provider::compaction::Tier::Small,
        paths: others.clone(),
        total_bytes: 0,
    };
    assert!(
        provider.can_subset_rewrite_current_small_files(&without, &listed.files),
        "a pick that leaves out the file a position delete names takes the subset rewrite"
    );
    assert!(
        rewrite_subset(&provider, &without, &listed).await,
        "it commits, carrying the file the delete names"
    );
    assert_eq!(
        (
            scan_sorted_ids(&provider).await,
            position_vectors(&provider)
        ),
        ((10..200).collect::<Vec<i64>>(), 1),
        "the carried file keeps its delete"
    );

    let listed = list_current(&provider).await;
    let deleted_name = file_name_of(&deleted_from[0].0).to_string();
    let others: Vec<(String, u64)> = listed
        .files
        .iter()
        .filter(|(path, _)| file_name_of(path) != deleted_name)
        .cloned()
        .collect();
    let with = provider.with_position_deleted_files(whole_set(&others), &listed.files);
    assert_eq!(
        with.paths.len(),
        2,
        "the next pick takes in the file the delete names: {:?}",
        with.paths
    );
    assert!(
        provider.can_subset_rewrite_current_small_files(&with, &listed.files),
        "a pick that holds every file a position delete names takes the subset rewrite"
    );
    assert!(
        provider
            .rewrite_current_snapshot_small_file_subset(
                &with,
                &listed.files,
                &listed.snapshot_id,
                listed.generation,
                listed.credits,
            )
            .await
            .expect("the subset rewrite runs"),
        "the subset rewrite commits"
    );
    assert!(
        provider
            .pk_deletion_strategy()
            .position_cache()
            .load()
            .is_empty(),
        "the commit retires the position deletes"
    );
    assert_eq!(
        scan_sorted_ids(&provider).await,
        (10..200).collect::<Vec<i64>>(),
        "the deleted rows stay deleted through the subset rewrite"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        (10..200).collect::<Vec<i64>>(),
        "and after a reopen"
    );
}

/// A table with no primary key that holds no position deletes takes the subset rewrite
/// even when the candidate is every file it holds: the pass merges them all into one
/// file and keeps every row, now and after a reopen. Regression guard for the pass that
/// sent such a candidate to the full rewrite, which holds writers off for its whole
/// encode — under steady ingest the picker's candidate covers every file whenever fewer
/// files than its width have piled up, so ingest stalled behind most passes.
#[tokio::test]
async fn pk_less_table_compacts_its_whole_file_set_by_subset() {
    const NAME: &str = "pk_less_whole_set";
    let schema = id_value_schema();
    let ctx = SessionContext::new();
    let (provider, _temp_dir) = create_cayenne_table_with_config(
        NAME,
        Arc::clone(&schema),
        one_file_per_append(),
        Vec::new(),
        ctx.runtime_env(),
    )
    .await;
    for i in 0..4 {
        insert_batch(&provider, id_value_rows(&schema, i * 50, 50)).await;
    }

    let listed = list_current(&provider).await;
    assert_eq!(listed.files.len(), 4, "fixture: one file per append");
    let candidate = whole_set(&listed.files);
    assert!(
        provider.can_subset_rewrite_current_small_files(&candidate, &listed.files),
        "a PK-less table holding no position deletes takes the subset rewrite for its whole file set"
    );
    assert!(
        provider
            .rewrite_current_snapshot_small_file_subset(
                &candidate,
                &listed.files,
                &listed.snapshot_id,
                listed.generation,
                listed.credits,
            )
            .await
            .expect("the subset rewrite runs"),
        "the subset rewrite commits"
    );
    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(
        scan_sorted_ids(&provider).await,
        expected,
        "the subset rewrite keeps every row"
    );
    let after = list_current(&provider).await.files;
    assert_eq!(after.len(), 1, "the four files merge into one: {after:?}");
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        expected,
        "after a restart the table holds the same rows"
    );
}

/// An inline flush publishes its file into the current snapshot as an append does,
/// moving `current_dir_generation`. One that lands while the pass encodes is carried
/// into the pass's snapshot like an append: its rows stay visible, now and after a
/// reopen. A snapshot published without the file would lose the rows, because the
/// flush has already removed them from the inline corpus.
#[tokio::test]
async fn pk_less_subset_rewrite_carries_an_inline_flush_that_raced_it() {
    const NAME: &str = "pk_less_subset_inline_flush";
    let schema = id_value_schema();
    let ctx = SessionContext::new();
    let (provider, _temp_dir) = create_cayenne_table_with_config(
        NAME,
        Arc::clone(&schema),
        // Inlining on: an append above the row cap lands as a file, one below it inline.
        VortexConfig {
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
        Vec::new(),
        ctx.runtime_env(),
    )
    .await;
    let file_rows = i64::try_from(crate::metadata::DEFAULT_INLINE_MAX_ROWS).expect("fits") + 100;
    for i in 0..4 {
        insert_batch(&provider, id_value_rows(&schema, i * file_rows, file_rows)).await;
    }
    let listed = list_current(&provider).await;
    assert_eq!(listed.files.len(), 4, "fixture: one file per append");
    let candidate = subset_candidate_of_first_two(&listed.files);

    // During the encode: a small append lands inline, and a flush writes it to a file.
    let racer = provider.clone_for_write();
    let racer_schema = Arc::clone(&schema);
    let listed_generation = listed.generation;
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            insert_batch(&racer, id_value_rows(&racer_schema, 100_000, 10)).await;
            assert_eq!(
                racer.cached_inlined_row_count(),
                10,
                "precondition: the small append is inlined"
            );
            racer
                .checkpoint_inlined_data()
                .await
                .expect("flush the inline rows to a file");
            assert_ne!(
                racer.current_dir_generation.load(Ordering::Relaxed),
                listed_generation,
                "precondition: the flush published its file as an append does"
            );
        })
    }));

    assert!(
        provider
            .rewrite_current_snapshot_small_file_subset(
                &candidate,
                &listed.files,
                &listed.snapshot_id,
                listed.generation,
                listed.credits,
            )
            .await
            .expect("the subset rewrite runs"),
        "the pass commits, carrying the flushed file"
    );
    assert!(
        provider.test_pre_rewrite_commit_hook.lock().is_none(),
        "the race ran inside the pass"
    );
    let expected: Vec<i64> = (0..4 * file_rows).chain(100_000..100_010).collect();
    assert_eq!(
        scan_sorted_ids(&provider).await,
        expected,
        "the flushed rows stay visible"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        expected,
        "after a restart the table holds the same rows"
    );
}

/// A file-unlinking retention delete removes a file the pass already read (the pass
/// holds a link to it, so the file outlives the unlink). The pass must not publish its
/// rows: it aborts, and the expired rows stay deleted, now and after a reopen. A commit
/// that only added files it had not listed published the re-encoded expired rows, and
/// the delete was undone.
#[tokio::test]
async fn pk_less_subset_rewrite_aborts_when_retention_unlinks_a_file_it_read() {
    subset_rewrite_aborts_when_retention_unlinks_a_picked_file(
        "pk_less_subset_retention_unlink",
        UnlinkWindow::AfterEncode,
    )
    .await;
}

/// A file-unlinking retention delete removes a file the pass picked after the pass
/// captured it and before its scan opens it. The scan reads the pass's own links to
/// the picked files, so the encode still succeeds; the commit then sees the file gone
/// and aborts, and the expired rows stay deleted. A scan of the source snapshot's
/// files would fail on the missing file instead.
#[tokio::test]
async fn pk_less_subset_rewrite_aborts_when_retention_unlinks_a_file_before_its_scan() {
    subset_rewrite_aborts_when_retention_unlinks_a_picked_file(
        "pk_less_subset_retention_unlink_pre_scan",
        UnlinkWindow::BeforeScan,
    )
    .await;
}

/// When, in a subset rewrite, the retention delete in
/// [`subset_rewrite_aborts_when_retention_unlinks_a_picked_file`] runs.
#[derive(Clone, Copy)]
enum UnlinkWindow {
    /// After the picked files are captured, before the scan opens them.
    BeforeScan,
    /// After the encode, before the commit.
    AfterEncode,
}

/// A table with no primary key whose retention reads `event_time`, with a period no
/// row reaches, so only an explicit retention-pattern delete expires rows, and four
/// files of 50 rows each, ids 0 to 199: every row of the first at time 1, the others
/// at 10, 20 and 30. Returns the table, its temp dir and its data dir.
async fn four_timed_files(
    name: &str,
    ctx: &SessionContext,
) -> (CayenneTableProvider, tempfile::TempDir, std::path::PathBuf) {
    let temp_dir = tempfile::tempdir().expect("temp dir created");
    let metadata_dir = temp_dir.path().join("metadata");
    let data_dir = temp_dir.path().join("data");
    std::fs::create_dir_all(&metadata_dir).expect("metadata dir created");
    let catalog = Arc::new(
        CayenneCatalog::new(format!(
            "sqlite://{}/cayenne.db",
            metadata_dir
                .to_str()
                .expect("metadata path should be UTF-8")
        ))
        .expect("catalog created"),
    ) as Arc<dyn MetadataCatalog>;
    catalog.init().await.expect("catalog initialized");
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "event_time",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
    ]));
    // A period no row reaches, so only the explicit delete below expires rows.
    let retention = crate::TimeRetentionFilterBuilder::try_new("event_time", u64::MAX, &schema)
        .expect("retention builder");
    let provider = CayenneTableProviderBuilder::new(catalog, ctx.runtime_env())
        .with_time_retention_filter_builder(retention)
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec![],
            on_conflict: None,
            base_path: data_dir.to_string_lossy().into_owned(),
            partition_column: None,
            vortex_config: one_file_per_append(),
        })
        .await
        .expect("retention table created");
    // Four files; every row of the first is at time 1, the others at 10 and later.
    for (i, time) in [1_i64, 10, 20, 30].into_iter().enumerate() {
        let start = i64::try_from(i).expect("fits") * 50;
        insert_batch(
            &provider,
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from((start..start + 50).collect::<Vec<_>>())),
                    Arc::new(TimestampNanosecondArray::from(vec![time; 50])),
                ],
            )
            .expect("batch"),
        )
        .await;
    }
    (provider, temp_dir, data_dir)
}

/// The retention-pattern delete of the rows before time 2, which unlinks the first
/// file of [`four_timed_files`]. Returns the count it reports.
async fn expire_the_first_timed_file(provider: &CayenneTableProvider, ctx: &SessionContext) -> u64 {
    let plan = provider
        .delete_from(
            &ctx.state(),
            vec![datafusion_expr::col("event_time").lt(datafusion_expr::lit(
                ScalarValue::TimestampNanosecond(Some(2), None),
            ))],
        )
        .await
        .expect("retention delete plan");
    let output = datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("retention delete executed");
    output[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::UInt64Array>()
        .expect("delete count is UInt64")
        .value(0)
}

async fn subset_rewrite_aborts_when_retention_unlinks_a_picked_file(
    name: &str,
    window: UnlinkWindow,
) {
    let ctx = SessionContext::new();
    let (provider, _temp_dir, data_dir) = four_timed_files(name, &ctx).await;
    let listed = list_current(&provider).await;
    assert_eq!(listed.files.len(), 4, "fixture: one file per append");
    let candidate = whole_set(&listed.files);
    assert!(provider.can_subset_rewrite_current_small_files(&candidate, &listed.files));

    // Inside the pass: the retention-pattern delete unlinks the expired file.
    let racer = provider.clone_for_write();
    let racer_ctx = ctx.clone();
    let hook = match window {
        UnlinkWindow::BeforeScan => Arc::clone(&provider.test_subset_rewrite_pre_scan_hook),
        UnlinkWindow::AfterEncode => Arc::clone(&provider.test_pre_rewrite_commit_hook),
    };
    *hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let deleted = expire_the_first_timed_file(&racer, &racer_ctx).await;
            assert_eq!(deleted, 50, "precondition: the expired file is deleted");
            assert!(
                !racer.has_pending_deletions(),
                "precondition: the delete unlinked the file rather than hiding its rows"
            );
        })
    }));

    assert!(
        !provider
            .rewrite_current_snapshot_small_file_subset(
                &candidate,
                &listed.files,
                &listed.snapshot_id,
                listed.generation,
                listed.credits,
            )
            .await
            .expect("the subset rewrite runs"),
        "the pass aborts: a file it read is gone"
    );
    assert!(hook.lock().is_none(), "the race ran inside the pass");
    assert_eq!(
        provider.get_current_snapshot_id(),
        listed.snapshot_id,
        "the pass published nothing"
    );
    let table_dir = data_dir.join(&provider.table_metadata.table_id);
    let leftover: Vec<String> = std::fs::read_dir(&table_dir)
        .expect("table dir listed")
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .filter(|name| name.starts_with("subset-src-"))
        .collect();
    assert!(
        leftover.is_empty(),
        "the pass removes its staging links: {leftover:?}"
    );
    let expected: Vec<i64> = (50..200).collect();
    assert_eq!(
        scan_sorted_ids(&provider).await,
        expected,
        "the expired rows stay deleted"
    );
    assert_eq!(
        ids_after_reopen(&provider, name).await,
        expected,
        "after a restart the expired rows are still deleted"
    );
}

/// A file-unlinking retention delete removes a file a position delete had hit. The
/// file's deletes go with it, from the catalog and from memory, and no later pass
/// keeps them.
#[tokio::test]
async fn retention_that_unlinks_a_file_retires_its_position_deletes() {
    const NAME: &str = "pk_less_retention_unlink_retires_deletes";
    let ctx = SessionContext::new();
    let (provider, _temp_dir, _data_dir) = four_timed_files(NAME, &ctx).await;
    delete_ids(&provider, &ctx, 10, 20).await;
    let table_id = provider.table_metadata.table_id.clone();
    let recorded = provider
        .catalog
        .get_table_delete_files(&table_id)
        .await
        .expect("delete files listed");
    let [delete] = recorded.as_slice() else {
        panic!("fixture: one delete recorded: {recorded:?}");
    };
    let first = file_name_of(
        delete
            .source_data_file_path
            .as_deref()
            .expect("fixture: a position delete names its file"),
    )
    .to_string();
    expire_the_first_timed_file(&provider, &ctx).await;
    assert!(
        provider
            .pk_deletion_strategy()
            .position_cache()
            .load()
            .keys()
            .all(|location| file_name_of(location) == first),
        "precondition: the retention delete unlinked the file rather than writing a vector"
    );
    assert!(
        !list_current(&provider)
            .await
            .files
            .iter()
            .any(|(path, _)| file_name_of(path) == first),
        "precondition: the first file is out of the snapshot"
    );

    let cfg = provider.context.compaction_picker_config();
    provider
        .new_files_since_last_compaction
        .store(cfg.trigger_files, Ordering::Release);
    provider
        .compact_current_snapshot_small_files()
        .await
        .expect("the pass runs");
    let kept: Vec<crate::metadata::DeleteFile> = provider
        .catalog
        .get_table_delete_files(&table_id)
        .await
        .expect("delete files listed")
        .into_iter()
        .filter(|row| {
            row.source_data_file_path.as_deref().map(file_name_of) == Some(first.as_str())
        })
        .collect();
    assert_eq!(
        (kept.len(), position_vectors(&provider)),
        (0, 0),
        "the unlinked file's deletes are gone from the catalog and from memory: {kept:?}"
    );
    let expected: Vec<i64> = (50..200).collect();
    assert_eq!(scan_sorted_ids(&provider).await, expected);
    assert_eq!(ids_after_reopen(&provider, NAME).await, expected);
}

/// A file-unlinking retention delete retires every delete row of the files it removes,
/// more than one SQLite statement can bind (32,766 parameters).
#[tokio::test]
async fn retention_retires_more_delete_rows_than_one_statement_binds() {
    const NAME: &str = "pk_less_retention_retires_many_rows";
    const ROWS: usize = 32_766;
    let ctx = SessionContext::new();
    let (provider, _temp_dir, _data_dir) = four_timed_files(NAME, &ctx).await;
    delete_ids(&provider, &ctx, 10, 20).await;
    let table_id = provider.table_metadata.table_id.clone();
    let recorded = provider
        .catalog
        .get_table_delete_files(&table_id)
        .await
        .expect("delete files listed");
    let [delete] = recorded.as_slice() else {
        panic!("fixture: one delete recorded: {recorded:?}");
    };
    provider
        .catalog
        .add_delete_files(
            (1..ROWS)
                .map(|copy| crate::metadata::DeleteFile {
                    delete_file_id: uuid::Uuid::now_v7().to_string(),
                    path: format!("{}.{copy}", delete.path),
                    ..delete.clone()
                })
                .collect(),
        )
        .await
        .expect("record more rows of the first file's delete");
    assert_eq!(
        provider
            .catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("delete files listed")
            .len(),
        ROWS,
        "fixture: the first file's delete rows"
    );

    expire_the_first_timed_file(&provider, &ctx).await;
    let left = provider
        .catalog
        .get_table_delete_files(&table_id)
        .await
        .expect("delete files listed")
        .len();
    assert_eq!(
        left, 0,
        "the retention delete retired every delete row of the file it unlinked"
    );
}

/// A file-based retention delete that unlinks a file after a small-file pass listed
/// it and before the pass captures it makes the pass abort, not fail: no error, and no
/// fall back to rewriting the whole table. The next pass merges what is left.
#[tokio::test]
async fn a_small_file_pass_aborts_when_retention_unlinks_a_file_it_listed() {
    const NAME: &str = "retention_unlinks_listed_file";
    let ctx = SessionContext::new();
    let temp_dir = tempfile::tempdir().expect("temp dir created");
    let metadata_dir = temp_dir.path().join("metadata");
    let data_dir = temp_dir.path().join("data");
    std::fs::create_dir_all(&metadata_dir).expect("metadata dir created");
    let catalog = Arc::new(
        CayenneCatalog::new(format!(
            "sqlite://{}/cayenne.db",
            metadata_dir
                .to_str()
                .expect("metadata path should be UTF-8")
        ))
        .expect("catalog created"),
    ) as Arc<dyn MetadataCatalog>;
    catalog.init().await.expect("catalog initialized");
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "event_time",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
    ]));
    // A period no row reaches, so only the explicit delete below expires rows.
    let retention = crate::TimeRetentionFilterBuilder::try_new("event_time", u64::MAX, &schema)
        .expect("retention builder");
    let provider = CayenneTableProviderBuilder::new(catalog, ctx.runtime_env())
        .with_time_retention_filter_builder(retention)
        .create(CreateTableOptions {
            table_name: NAME.to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec![],
            on_conflict: None,
            base_path: data_dir.to_string_lossy().into_owned(),
            partition_column: None,
            vortex_config: four_file_count_trigger(),
        })
        .await
        .expect("retention table created");
    provider
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
    // Four files; every row of the first is at time 1, the others at 10 and later.
    for (i, time) in [1_i64, 10, 20, 30].into_iter().enumerate() {
        let start = i64::try_from(i).expect("fits") * 50;
        insert_batch(
            &provider,
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from((start..start + 50).collect::<Vec<_>>())),
                    Arc::new(TimestampNanosecondArray::from(vec![time; 50])),
                ],
            )
            .expect("batch"),
        )
        .await;
    }
    // The writes' post-write maintenance rebuilds the snapshot manifests under
    // `compaction_lock`, and a rebuild that found the lock held runs again on its
    // own task once the flush has returned. A pass that reaches the lock inside
    // either window declines as `DeclinedLockBusy` before it lists (as in
    // #16128): wait both out.
    wait_out_maintenance(&provider).await;
    let snapshot_before = provider.get_current_snapshot_id();
    let cfg = provider.context.compaction_picker_config();
    provider
        .new_files_since_last_compaction
        .store(cfg.trigger_files, Ordering::Release);

    // After the pass lists the four files: the retention-pattern delete unlinks the first.
    let racer = provider.clone_for_write();
    let racer_ctx = ctx.clone();
    *provider.test_after_small_file_list_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let plan = racer
                .delete_from(
                    &racer_ctx.state(),
                    vec![datafusion_expr::col("event_time").lt(datafusion_expr::lit(
                        ScalarValue::TimestampNanosecond(Some(2), None),
                    ))],
                )
                .await
                .expect("retention delete plan");
            datafusion::physical_plan::collect(plan, racer_ctx.task_ctx())
                .await
                .expect("retention delete executed");
            assert!(
                !racer.has_pending_deletions(),
                "precondition: the delete unlinked the file rather than hiding its rows"
            );
        })
    }));
    assert!(
        !provider
            .compact_current_snapshot_small_files()
            .await
            .expect("the pass aborts without an error"),
        "the pass that listed the unlinked file aborts"
    );
    assert!(
        provider.test_after_small_file_list_hook.lock().is_none(),
        "the race ran inside the pass"
    );
    assert_eq!(
        provider.last_small_file_compact_path(),
        LastSmallFileCompactPath::None,
        "the pass neither merged nor fell back to rewriting the table"
    );
    assert_eq!(
        provider.get_current_snapshot_id(),
        snapshot_before,
        "the pass published nothing"
    );
    assert_eq!(
        list_current(&provider).await.files.len(),
        3,
        "the retention delete unlinked the expired file in place"
    );
    let expected: Vec<i64> = (50..200).collect();
    assert_eq!(scan_sorted_ids(&provider).await, expected);
    assert_eq!(ids_after_reopen(&provider, NAME).await, expected);
}

/// A pipelined append reserves its write (stage A) and publishes it later (stage B), both
/// under `write_lock`, into the snapshot it reserved against. A pass that reaches its
/// commit between the two waits for the publish, then carries the append's files: the
/// append succeeds and every row stays visible. A commit that replaced the snapshot first
/// left the publish with a vanished target, which failed the append and left the table
/// refusing every later write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pk_less_subset_rewrite_waits_out_a_pipelined_append() {
    const NAME: &str = "pk_less_subset_pipelined";
    let schema = id_value_schema();
    let ctx = SessionContext::new();
    let (provider, _temp_dir) = create_cayenne_table_with_config(
        NAME,
        Arc::clone(&schema),
        VortexConfig {
            cdc_durability: crate::metadata::CdcDurability::File,
            ..one_file_per_append()
        },
        Vec::new(),
        ctx.runtime_env(),
    )
    .await;
    for i in 0..4 {
        insert_batch(&provider, id_value_rows(&schema, i * 50, 50)).await;
    }
    let listed = list_current(&provider).await;
    assert_eq!(listed.files.len(), 4, "fixture: one file per append");
    let candidate = subset_candidate_of_first_two(&listed.files);

    let staged = provider
        .write_cdc_append_stream(
            single_batch_stream(id_value_rows(&schema, 1_000, 50)),
            &ctx.task_ctx(),
        )
        .await
        .expect("stage the append");
    assert!(
        staged.has_pending_finalize(),
        "precondition: the append is pipelined, its publish still to come"
    );

    // Stage B runs after the pass has had its chance to commit: a commit that waits for the
    // publish leaves the snapshot alone meanwhile, and one that does not replaces it at once.
    let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
    let watcher = provider.clone_for_write();
    let source_snapshot_id = listed.snapshot_id.clone();
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            tokio::spawn(async move {
                let replaced_while_in_flight =
                    tokio::time::timeout(Duration::from_millis(500), async {
                        while watcher.get_current_snapshot_id() == source_snapshot_id {
                            tokio::time::sleep(Duration::from_millis(1)).await;
                        }
                    })
                    .await
                    .is_ok();
                let _ = finished_tx.send((replaced_while_in_flight, staged.finish().await));
            });
        })
    }));

    assert!(
        provider
            .rewrite_current_snapshot_small_file_subset(
                &candidate,
                &listed.files,
                &listed.snapshot_id,
                listed.generation,
                listed.credits,
            )
            .await
            .expect("the subset rewrite runs"),
        "the pass commits after the publish"
    );
    let (replaced_while_in_flight, published) = finished_rx.await.expect("the publish ran");
    assert!(
        !replaced_while_in_flight,
        "the pass replaced the snapshot while the append was in flight"
    );
    assert_eq!(
        published.expect("the pipelined append publishes"),
        50,
        "the append publishes its rows"
    );

    let expected: Vec<i64> = (0..200).chain(1_000..1_050).collect();
    assert_eq!(
        scan_sorted_ids(&provider).await,
        expected,
        "every row, the pipelined append's included, stays visible"
    );
    insert_batch(&provider, id_value_rows(&schema, 2_000, 50)).await;
    let expected: Vec<i64> = expected.into_iter().chain(2_000..2_050).collect();
    assert_eq!(
        scan_sorted_ids(&provider).await,
        expected,
        "the table takes later writes"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        expected,
        "after a restart the table holds the same rows"
    );
}

/// A pass that found nothing to merge retires the trigger credits its listing covered, down to
/// one short of the trigger: the next write then admits a pass that re-checks the files it
/// declined, which may be a file short of qualifying. Credits a write counted after the pass
/// sampled them stay, and nothing is retired once the snapshot was replaced.
#[tokio::test]
async fn a_declined_pass_leaves_the_next_write_due_a_pass() {
    let schema = id_value_schema();
    let ctx = SessionContext::new();
    let (provider, _temp_dir) = create_cayenne_table_with_config(
        "pk_less_declined_credits",
        Arc::clone(&schema),
        one_file_per_append(),
        Vec::new(),
        ctx.runtime_env(),
    )
    .await;
    insert_batch(&provider, id_value_rows(&schema, 0, 50)).await;
    let snapshot_id = provider.get_current_snapshot_id();
    let trigger = provider.context.compaction_picker_config().trigger_files;
    assert!(trigger >= 2, "fixture: a trigger of at least two files");
    let counter = &provider.new_files_since_last_compaction;

    // The pass saw exactly a trigger's worth of credits and declined: one short of the trigger
    // stays, so no idle trigger lists the table...
    counter.store(trigger, Ordering::Release);
    provider
        .retire_listed_small_file_credits(&snapshot_id, trigger, trigger)
        .await;
    assert_eq!(counter.load(Ordering::Acquire), trigger - 1);
    assert!(
        !provider.post_write_compaction_due(),
        "an idle table is not due a pass"
    );
    // ...and the next write's file makes it due one that re-checks.
    provider.record_current_snapshot_files_added(1);
    assert!(
        provider.post_write_compaction_due(),
        "the next write admits a pass over the files the declined pass saw"
    );

    // Credits counted after the sample stay on top of what the declined listing kept.
    counter.store(trigger + 20, Ordering::Release);
    provider
        .retire_listed_small_file_credits(&snapshot_id, trigger, trigger)
        .await;
    assert_eq!(
        counter.load(Ordering::Acquire),
        20 + (trigger - 1),
        "the credits counted after the sample stay on top of the ones the listing kept"
    );

    // A replacement restarts the count: a pass over the replaced snapshot retires nothing.
    counter.store(trigger, Ordering::Release);
    provider
        .retire_listed_small_file_credits("a-replaced-snapshot", trigger, trigger)
        .await;
    assert_eq!(
        counter.load(Ordering::Acquire),
        trigger,
        "nothing is retired once the snapshot changed"
    );
}

/// A small file published after a pass listed a snapshot that did not qualify is
/// absent from that listing, and its credit has to survive retirement. The pass
/// declines, and the credit it kept — on top of the ones the declined files still
/// hold — is enough for the retry to compact the file. No later write is required.
#[tokio::test]
async fn a_small_file_landing_during_a_declined_pass_is_compacted_without_another_write() {
    const NAME: &str = "pk_less_raced_qualifying_file";
    let schema = id_value_schema();
    let ctx = SessionContext::new();
    let (provider, _temp_dir) = create_cayenne_table_with_config(
        NAME,
        Arc::clone(&schema),
        four_file_count_trigger(),
        Vec::new(),
        ctx.runtime_env(),
    )
    .await;
    let trigger = provider.context.compaction_picker_config().trigger_files;
    assert_eq!(trigger, 4, "fixture: four files qualify the tier by count");
    // Every append here schedules a pass of its own. Hold that worker off, so the
    // two passes this test runs are the only ones and find the compaction lock free.
    provider
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
    for i in 0..3 {
        insert_batch(&provider, id_value_rows(&schema, i * 50, 50)).await;
    }
    wait_out_maintenance(&provider).await;
    let listed_before = list_current(&provider).await;
    assert_eq!(
        listed_before.files.len(),
        3,
        "fixture: three small files, one short of the count trigger"
    );
    let picker_cfg = provider.context.compaction_picker_config();
    assert!(
        provider
            .pick_small_file_candidates(&listed_before.files, &picker_cfg)
            .is_none(),
        "fixture: three files do not qualify"
    );

    // Three small files are one short of the count trigger, so the gate would not
    // list them. The extra credit is what a non-small file in the same directory
    // contributes: the pass lists, the picker still declines, and the qualifying
    // small file lands in the hook after the counter was sampled.
    provider
        .new_files_since_last_compaction
        .store(trigger, Ordering::Release);
    let appending = provider.clone_for_write();
    let appended = Arc::new(AtomicBool::new(false));
    let appended_flag = Arc::clone(&appended);
    let raced_schema = Arc::clone(&schema);
    *provider.test_after_small_file_list_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            insert_batch(&appending, id_value_rows(&raced_schema, 1_000, 50)).await;
            appended_flag.store(true, Ordering::Release);
        })
    }));

    let snapshot_before = provider.get_current_snapshot_id();
    assert!(
        !provider
            .compact_current_snapshot_small_files()
            .await
            .expect("the pass that listed three files runs"),
        "the listing of three files declines"
    );
    assert!(
        appended.load(Ordering::Acquire),
        "precondition: the fourth small file landed after the listing"
    );
    assert_eq!(
        provider.get_current_snapshot_id(),
        snapshot_before,
        "the declined pass publishes nothing"
    );
    let listed_after_race = list_current(&provider).await;
    assert_eq!(
        listed_after_race.files.len(),
        4,
        "the raced file is in the snapshot the declined pass did not list"
    );
    assert_eq!(
        provider
            .new_files_since_last_compaction
            .load(Ordering::Acquire),
        trigger,
        "retirement keeps the raced file's credit on top of the declined listing"
    );
    assert!(
        provider.post_write_compaction_due(),
        "the retry is due without another write"
    );

    // Leave the coalesced worker claimed so the retry's own schedule cannot start
    // a second pass under these assertions. The raced append's debounced
    // maintenance rebuilds the manifest under the compaction lock; let it finish
    // first, so the retry does not find the lock held and decline.
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the raced append's maintenance");
    while provider
        .manifest_rebuild_retry_scheduled
        .load(Ordering::Acquire)
    {
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    drop(provider.compaction_lock.write().await);
    assert!(
        provider
            .compact_current_snapshot_small_files()
            .await
            .expect("the retry runs"),
        "the retry compacts the file the declined pass missed"
    );
    let listed_after_retry = list_current(&provider).await;
    assert!(
        listed_after_retry.files.len() < 4,
        "the retry merged the four small files, left {}",
        listed_after_retry.files.len()
    );
    let expected: Vec<i64> = (0..150).chain(1_000..1_050).collect();
    assert_eq!(
        scan_sorted_ids(&provider).await,
        expected,
        "every row, the raced file's included, stays visible"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        expected,
        "after a restart the table holds the same rows"
    );
}

/// Writes whose post-write maintenance finds `compaction_lock` held arm the manifest
/// rebuild retry, and the post-write compaction pass they schedule declines on the same
/// held lock and ends. The table is still due a pass, and no further write comes to
/// schedule one. Once the lock is free the retry rebuilds the manifest, and the table
/// must then be consolidated without another write.
#[tokio::test]
async fn a_pass_declined_on_a_held_lock_runs_after_the_manifest_rebuild_retry() {
    const NAME: &str = "pk_less_declined_on_held_lock";
    let schema = id_value_schema();
    let ctx = SessionContext::new();
    let (provider, _temp_dir) = create_cayenne_table_with_config(
        NAME,
        Arc::clone(&schema),
        four_file_count_trigger(),
        Vec::new(),
        ctx.runtime_env(),
    )
    .await;
    let trigger = provider.context.compaction_picker_config().trigger_files;
    assert_eq!(trigger, 4, "fixture: four files qualify the tier by count");

    let held = provider.hold_compaction().await;
    for i in 0..4 {
        insert_batch(&provider, id_value_rows(&schema, i * 50, 50)).await;
    }
    provider
        .flush_pending_maintenance()
        .await
        .expect("the writes' maintenance runs while the lock is held");
    assert!(
        provider
            .manifest_rebuild_retry_scheduled
            .load(Ordering::Acquire),
        "precondition: the maintenance found the lock held and armed the manifest rebuild retry"
    );
    // With the lock still held, an idle worker means the scheduled pass declined and ended.
    for _ in 0..5_000 {
        if provider.post_write_compaction_state.load(Ordering::Acquire)
            == super::super::COALESCED_TASK_IDLE
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    assert_eq!(
        provider.post_write_compaction_state.load(Ordering::Acquire),
        super::super::COALESCED_TASK_IDLE,
        "precondition: the post-write pass declined on the held lock and ended"
    );
    assert!(
        provider.post_write_compaction_due(),
        "precondition: the declined pass left the table due a pass"
    );
    assert_eq!(
        list_current(&provider).await.files.len(),
        4,
        "precondition: nothing compacted while the lock was held"
    );

    drop(held);
    provider
        .drain_in_flight_maintenance()
        .await
        .expect("drain the retry and the pass it schedules");
    let files = list_current(&provider).await.files.len();
    assert!(
        files < 4,
        "the table must be consolidated once the lock is free, with no further write; it still has {files} files"
    );
    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(
        scan_sorted_ids(&provider).await,
        expected,
        "every row stays visible"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        expected,
        "after a restart the table holds the same rows"
    );
}

/// A compaction committed in place keeps the snapshot id, so it retires its
/// inputs' secondary index runs itself, as a change of snapshot does: a table
/// nobody scans after the pass still returns their memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compaction_in_place_retires_its_inputs_index_runs_without_a_scan() {
    use crate::metadata::ObjectStoreConfig;
    use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
    use object_store::memory::InMemory;

    const NAME: &str = "flat_index_runs";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog = ObjectNativeCatalog::open_or_create_at(
        Arc::clone(&bucket),
        ObjectStorePath::from("state/cayenne/v1/catalog"),
        "s3://bucket/state/cayenne/v1",
    )
    .await
    .expect("open the object-native catalog");
    catalog.init().await.expect("init the catalog");
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder(NAME)
    );
    let schema = id_value_schema();
    let ctx = SessionContext::new();
    let provider = CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: Arc::clone(&bucket),
        })
        .with_secondary_indexes(vec![vec!["id".to_string()]])
        .create(CreateTableOptions {
            table_name: NAME.to_string(),
            schema: Arc::clone(&schema),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: four_file_count_trigger(),
        })
        .await
        .expect("create the placed table");
    assert!(
        provider.data_in_object_native_location(),
        "precondition: the table is placed"
    );
    for i in 0..4 {
        insert_batch(&provider, id_value_rows(&schema, i * 100, 100)).await;
    }
    let listed = list_current(&provider).await;
    assert_eq!(listed.files.len(), 4, "fixture: one file per append");
    let index = provider
        .lookup_index
        .as_ref()
        .map(Arc::clone)
        .expect("the table keeps a lookup index");
    let covered = |paths: &[&str]| {
        let view = index.published();
        paths.iter().filter(|path| view.covers(path)).count()
    };
    let all: Vec<&str> = listed.files.iter().map(|(path, _)| path.as_str()).collect();
    // Point lookups build the index over every file.
    let lookups = SessionContext::new();
    lookups
        .register_table("t", Arc::new(provider.clone_for_write()))
        .expect("register the table");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while covered(&all) < all.len() {
        assert!(
            std::time::Instant::now() < deadline,
            "the lookup index never covered the four files: {} of {}",
            covered(&all),
            all.len()
        );
        lookups
            .sql("SELECT value FROM t WHERE id = 7")
            .await
            .expect("plan the lookup")
            .collect()
            .await
            .expect("run the lookup");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let candidate = subset_candidate_of_first_two(&listed.files);
    // The lookups built the runs after the reconcile of this file set, so no
    // reconcile has seen the inputs live: only the commit can retire them.
    let now = list_current(&provider).await;
    assert_eq!(now.files.len(), 4, "fixture: no write since the listing");
    let committed = provider
        .rewrite_current_snapshot_small_file_subset(
            &candidate,
            &now.files,
            &now.snapshot_id,
            now.generation,
            now.credits,
        )
        .await
        .expect("the subset rewrite runs");
    assert!(committed, "the pass committed");
    assert_eq!(
        provider.get_current_snapshot_id(),
        listed.snapshot_id,
        "precondition: the pass committed in place"
    );

    // No scan from here, and no waiting: the commit itself retired the
    // inputs' runs before it returned.
    let inputs: Vec<&str> = candidate.paths.clone();
    assert_eq!(
        covered(&inputs),
        0,
        "the lookup index still holds runs of {} of the pass's {} inputs",
        covered(&inputs),
        inputs.len()
    );
    let unpicked: Vec<&str> = all[2..].to_vec();
    assert_eq!(
        covered(&unpicked),
        2,
        "the files the pass left keep their runs"
    );
}

/// A table whose data is in the object-native location commits its subset
/// rewrite in place: it reads its picked files where they are, and its commit
/// replaces them with the files it wrote in the current snapshot, which keeps
/// its id. A file appended during the encode stays where its append put it and
/// is not named by the commit. No store request is a copy, the current
/// snapshot names the late file, the unpicked files and the outputs but not the
/// picked files, the unpicked files and the late file still owe a pass, and every
/// row is there, now and after a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_append_during_compaction_stays_in_place() {
    use crate::metadata::ObjectStoreConfig;
    use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
    use object_store::memory::InMemory;
    use object_store_sim::Op;
    use object_store_sim::fault::FaultStore;

    const NAME: &str = "flat_late_append";
    let faults = Arc::new(FaultStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let bucket: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
    let open_catalog = || async {
        let catalog = ObjectNativeCatalog::open_or_create_at(
            Arc::clone(&bucket),
            ObjectStorePath::from("state/cayenne/v1/catalog"),
            "s3://bucket/state/cayenne/v1",
        )
        .await
        .expect("open the object-native catalog");
        catalog.init().await.expect("init the catalog");
        catalog
    };
    let catalog = open_catalog().await;
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder(NAME)
    );
    let store_config = || ObjectStoreConfig {
        url: url::Url::parse(&data_url).expect("data url"),
        store: Arc::clone(&bucket),
    };
    let schema = id_value_schema();
    let ctx = SessionContext::new();
    let provider = CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
        .with_object_store(store_config())
        .create(CreateTableOptions {
            table_name: NAME.to_string(),
            schema: Arc::clone(&schema),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: four_file_count_trigger(),
        })
        .await
        .expect("create the placed table");
    assert!(
        provider.data_in_object_native_location(),
        "precondition: the table is placed"
    );
    // No background pass: the trigger counter this test reads is the pass's own.
    provider
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
    for i in 0..4 {
        insert_batch(&provider, id_value_rows(&schema, i * 100, 100)).await;
    }
    let listed = list_current(&provider).await;
    assert_eq!(listed.files.len(), 4, "fixture: one file per append");
    let candidate = subset_candidate_of_first_two(&listed.files);

    // During the encode, an append commits a file into the snapshot the pass read.
    let racer = provider.clone_for_write();
    let racer_schema = Arc::clone(&schema);
    let source = listed.snapshot_id.clone();
    let late: Arc<ParkingMutex<Vec<String>>> = Arc::default();
    let late_seen = Arc::clone(&late);
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let before: HashSet<String> = racer
                .list_snapshot_files_with_sizes(&source)
                .await
                .expect("source files")
                .into_iter()
                .map(|(name, _)| name)
                .collect();
            insert_batch(&racer, id_value_rows(&racer_schema, 100_000, 100)).await;
            *late_seen.lock() = racer
                .list_snapshot_files_with_sizes(&source)
                .await
                .expect("source files")
                .into_iter()
                .map(|(name, _)| name)
                .filter(|name| !before.contains(name))
                .collect();
        })
    }));

    let seen = faults.log().len();
    let committed = provider
        .rewrite_current_snapshot_small_file_subset(
            &candidate,
            &listed.files,
            &listed.snapshot_id,
            listed.generation,
            listed.credits,
        )
        .await
        .expect("the subset rewrite runs");
    let copies = faults.log()[seen..]
        .iter()
        .filter(|applied| matches!(applied.op, Op::Copy | Op::Rename))
        .count();
    let late = late.lock().clone();
    let current = provider.get_current_snapshot_id();
    let named: HashSet<String> = provider
        .catalog()
        .get_snapshot_files(provider.table_id(), &current)
        .await
        .expect("the new snapshot's manifest")
        .into_iter()
        .map(|file| file.file_path)
        .collect();
    let unpicked: Vec<&str> = listed
        .files
        .iter()
        .skip(2)
        .map(|(name, _)| name.as_str())
        .collect();
    let picked_named = candidate
        .paths
        .iter()
        .filter(|name| named.contains(**name))
        .count();
    let expected: Vec<i64> = (0..400).chain(100_000..100_100).collect();
    let rows = scan_sorted_ids(&provider).await;
    let credits = provider
        .new_files_since_last_compaction
        .load(Ordering::Acquire);

    // Hand the post-write task back, or the drain waits on it forever.
    provider
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_IDLE, Ordering::Release);
    provider.quiesce().await;
    let reopen_ctx = SessionContext::new();
    let reopened =
        CayenneTableProviderBuilder::new(Arc::new(open_catalog().await), reopen_ctx.runtime_env())
            .with_object_store(store_config())
            .open(NAME)
            .await
            .expect("reopen the placed table");
    let hook_taken = provider.test_pre_rewrite_commit_hook.lock().is_none();
    let reopened_rows = scan_sorted_ids(&reopened).await;
    assert_eq!(
        (
            committed,
            hook_taken,
            copies,
            late.len(),
            late.iter().all(|name| named.contains(name)),
            unpicked.iter().all(|name| named.contains(*name)),
            picked_named,
            named.len(),
            current == listed.snapshot_id,
            credits,
            rows,
            reopened_rows,
        ),
        (
            true,
            true,
            0,
            1,
            true,
            true,
            0,
            // Two unpicked files, the late file and the pass's one output.
            4,
            true,
            // The two unpicked files and the late file still owe a pass.
            3,
            expected.clone(),
            expected,
        ),
        "committed, the append raced the pass, copies, the late file named in the current snapshot {named:?}, the unpicked files named, the picked files named, files named, the snapshot kept, the trigger counter, rows now and after a reopen"
    );
}

/// A table with no primary key in the object-native location, four files of 100
/// rows each (ids 0..400), its post-write compaction held off.
struct PlacedFourFiles {
    bucket: Arc<dyn ObjectStore>,
    name: &'static str,
    data_url: String,
    provider: CayenneTableProvider,
    ctx: SessionContext,
}

impl PlacedFourFiles {
    async fn new(name: &'static str) -> Self {
        let bucket: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let catalog = Self::open_catalog(&bucket).await;
        let data_url = format!(
            "s3://bucket/{}/{}/data",
            catalog.datasets_prefix(),
            crate::metastore::object_native::new_dataset_folder(name)
        );
        let schema = id_value_schema();
        let ctx = SessionContext::new();
        let provider = CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
            .with_object_store(Self::store_config(&bucket, &data_url))
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema: Arc::clone(&schema),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config: four_file_count_trigger(),
            })
            .await
            .expect("create the placed table");
        provider
            .post_write_compaction_state
            .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
        for i in 0..4 {
            insert_batch(&provider, id_value_rows(&schema, i * 100, 100)).await;
        }
        provider
            .flush_pending_maintenance()
            .await
            .expect("the writes' post-write maintenance");
        Self {
            bucket,
            name,
            data_url: provider.table_path_str().to_string(),
            provider,
            ctx,
        }
    }

    async fn open_catalog(
        bucket: &Arc<dyn ObjectStore>,
    ) -> crate::metastore::object_native::ObjectNativeCatalog {
        let catalog = crate::metastore::object_native::ObjectNativeCatalog::open_or_create_at(
            Arc::clone(bucket),
            ObjectStorePath::from("state/cayenne/v1/catalog"),
            "s3://bucket/state/cayenne/v1",
        )
        .await
        .expect("open the object-native catalog");
        catalog.init().await.expect("init the catalog");
        catalog
    }

    fn store_config(
        bucket: &Arc<dyn ObjectStore>,
        data_url: &str,
    ) -> crate::metadata::ObjectStoreConfig {
        crate::metadata::ObjectStoreConfig {
            url: url::Url::parse(data_url).expect("data url"),
            store: Arc::clone(bucket),
        }
    }

    /// Hand the post-write task back and quiesce the table, then open it again
    /// from its catalog, as a restart does.
    async fn reopen(&self) -> CayenneTableProvider {
        self.provider
            .post_write_compaction_state
            .store(super::super::COALESCED_TASK_IDLE, Ordering::Release);
        self.provider.quiesce().await;
        let ctx = SessionContext::new();
        CayenneTableProviderBuilder::new(
            Arc::new(Self::open_catalog(&self.bucket).await),
            ctx.runtime_env(),
        )
        .with_object_store(Self::store_config(&self.bucket, &self.data_url))
        .open(self.name)
        .await
        .expect("reopen the placed table")
    }
}

/// A compaction in place whose input another writer of the table took out of
/// the snapshot after the pass looked up its inputs, with the pass already
/// holding writers, loses on the record's input guard: the pass reports
/// nothing committed, the catalog keeps the other writer's change, and no row
/// of the taken file comes back through the pass's outputs, nor is any row of
/// the other picked file doubled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compaction_in_place_loses_to_a_writer_that_took_an_input() {
    let placed = PlacedFourFiles::new("flat_in_place_input_taken").await;
    let provider = &placed.provider;
    let listed = list_current(provider).await;
    assert_eq!(listed.files.len(), 4, "fixture: one file per append");
    let candidate = subset_candidate_of_first_two(&listed.files);
    let taken = candidate.paths[0].to_string();

    // Inside the commit, writers held: another writer of the table retires
    // the first picked file through the catalog, writing nothing in its place.
    let catalog = Arc::clone(provider.catalog());
    let table_id = provider.table_id().to_string();
    let snapshot = listed.snapshot_id.clone();
    let race_input = taken.clone();
    *provider.test_in_place_before_buffer_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            catalog
                .commit_replace_files(
                    &table_id,
                    &snapshot,
                    &[race_input],
                    &[],
                    crate::catalog::SnapshotManifest {
                        files: &[],
                        full_text_runs: &[],
                        lookup_runs: &[],
                    },
                )
                .await
                .expect("the other writer takes the file");
        })
    }));

    let committed = provider
        .rewrite_current_snapshot_small_file_subset(
            &candidate,
            &listed.files,
            &listed.snapshot_id,
            listed.generation,
            listed.credits,
        )
        .await
        .expect("the pass runs");
    let hook_ran = provider.test_in_place_before_buffer_hook.lock().is_none();
    let reopened = placed.reopen().await;
    let named: BTreeSet<String> = reopened
        .catalog()
        .get_snapshot_files(reopened.table_id(), &listed.snapshot_id)
        .await
        .expect("the snapshot's manifest")
        .into_iter()
        .map(|file| file.file_path)
        .collect();
    let expected_named: BTreeSet<String> = listed
        .files
        .iter()
        .map(|(name, _)| name.clone())
        .filter(|name| *name != taken)
        .collect();
    let rows = scan_sorted_ids(&reopened).await;
    let mut distinct = rows.clone();
    distinct.dedup();
    assert_eq!(
        (
            committed,
            hook_ran,
            reopened.get_current_snapshot_id() == listed.snapshot_id,
            named == expected_named,
            rows.len(),
            distinct.len(),
        ),
        (false, true, true, true, 300, 300),
        "committed, the other writer ran inside the commit, the snapshot kept, the files named {named:?} (expected {expected_named:?}), rows, distinct rows"
    );
}

/// On a table in the object-native location, a delete that takes a file out of
/// the current snapshot after a small-file pass listed it, and before the pass
/// reads it, makes the pass abort, not fail: no error, and no fall back to
/// rewriting the whole table.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_small_file_pass_aborts_when_a_delete_removes_a_placed_file_it_listed() {
    let placed = PlacedFourFiles::new("flat_delete_removes_listed_file").await;
    let (provider, ctx) = (&placed.provider, &placed.ctx);
    let snapshot_before = provider.get_current_snapshot_id();
    let cfg = provider.context.compaction_picker_config();
    provider
        .new_files_since_last_compaction
        .store(cfg.trigger_files, Ordering::Release);

    // After the pass lists the four files: a delete of every row of the first.
    let racer = provider.clone_for_write();
    let racer_ctx = ctx.clone();
    *provider.test_after_small_file_list_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let plan = racer
                .delete_from(
                    &racer_ctx.state(),
                    vec![datafusion_expr::col("id").lt(datafusion_expr::lit(100_i64))],
                )
                .await
                .expect("delete plan");
            datafusion::physical_plan::collect(plan, racer_ctx.task_ctx())
                .await
                .expect("delete executed");
            assert!(
                !racer.has_rows_hidden_from_file_statistics(),
                "precondition: the delete removed the file rather than hiding its rows"
            );
        })
    }));
    assert!(
        !provider
            .compact_current_snapshot_small_files()
            .await
            .expect("the pass aborts without an error"),
        "the pass that listed the removed file aborts"
    );
    assert!(
        provider.test_after_small_file_list_hook.lock().is_none(),
        "the race ran inside the pass"
    );
    assert_eq!(
        provider.last_small_file_compact_path(),
        LastSmallFileCompactPath::None,
        "the pass neither merged nor fell back to rewriting the table"
    );
    assert_eq!(
        provider.get_current_snapshot_id(),
        snapshot_before,
        "the pass published nothing"
    );
    assert_eq!(
        list_current(provider).await.files.len(),
        3,
        "the delete took the emptied file out of the snapshot"
    );
    let expected: Vec<i64> = (100..400).collect();
    assert_eq!(scan_sorted_ids(provider).await, expected);
    assert_eq!(scan_sorted_ids(&placed.reopen().await).await, expected);
}

/// A retention pass that lands while a small-file pass encodes, on a table in
/// the object-native location, and expires every id below `below`: it takes
/// each file whose rows have all expired out of the snapshot, and writes a
/// vector for a file it expires in part. Neither that pass nor the next one
/// fails, and the table serves every live row once and no expired row, also
/// after a restart.
async fn retention_during_a_small_file_pass(name: &'static str, below: i64) {
    let placed = PlacedFourFiles::new(name).await;
    let provider = &placed.provider;
    let cfg = provider.context.compaction_picker_config();
    provider
        .new_files_since_last_compaction
        .store(cfg.trigger_files, Ordering::Release);

    let mut retention = provider.clone_for_write();
    retention.retention_filters = vec![datafusion_expr::col("id").lt(datafusion_expr::lit(below))];
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            assert_eq!(
                retention
                    .apply_retention_filters()
                    .await
                    .expect("the retention pass"),
                RetentionPass::Deleted(u64::try_from(below).expect("a count"))
            );
        })
    }));
    tokio::time::timeout(
        Duration::from_secs(60),
        provider.compact_current_snapshot_small_files(),
    )
    .await
    .expect("the small-file pass ends")
    .expect("the small-file pass runs without an error");
    assert!(
        provider.test_pre_rewrite_commit_hook.lock().is_none(),
        "retention ran inside the small-file pass"
    );
    let expected: Vec<i64> = (below..400).collect();
    assert_eq!(scan_sorted_ids(provider).await, expected);
    let listed = list_current(provider).await;
    assert!(
        listed.files.len() < 4,
        "the file whose rows all expired is out of the snapshot: {:?}",
        listed.files
    );

    provider
        .new_files_since_last_compaction
        .store(cfg.trigger_files, Ordering::Release);
    tokio::time::timeout(
        Duration::from_secs(60),
        provider.compact_current_snapshot_small_files(),
    )
    .await
    .expect("the next small-file pass ends")
    .expect("the next small-file pass runs without an error");
    assert_eq!(scan_sorted_ids(provider).await, expected);
    assert_eq!(scan_sorted_ids(&placed.reopen().await).await, expected);
}

/// Every expired row is in the first file, so retention writes no vector.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retention_pass_that_only_removes_a_file_during_a_small_file_pass_serves_every_live_row_once()
 {
    retention_during_a_small_file_pass("flat_retention_removes_during_small_file_pass", 100).await;
}

/// Retention also expires half of the second file, which gets a vector.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retention_pass_during_a_small_file_pass_serves_every_live_row_once() {
    retention_during_a_small_file_pass("flat_retention_during_small_file_pass", 150).await;
}

/// A flush writes the inline rows of the generation it read, never an older
/// generation another reader stored into the shared inline cache meanwhile. Readers
/// populate that cache concurrently and the last store wins, so a scan that began
/// before an append can store its view after the flush populated the cache for the
/// append. The flush then clears every inline row; had it flushed the older view,
/// the append's rows would be in no file and no longer inline: acknowledged and
/// gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_writes_the_inline_rows_it_read_not_an_older_view_another_reader_stored() {
    const NAME: &str = "inline_flush_stale_view";
    let schema = id_value_schema();
    let ctx = SessionContext::new();
    let (provider, _temp_dir) = create_cayenne_table_with_config(
        NAME,
        Arc::clone(&schema),
        // Inlining on (an append below the row cap lands inline), no background pass.
        VortexConfig {
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
        Vec::new(),
        ctx.runtime_env(),
    )
    .await;

    // A: inline, then read, so the shared cache holds A's generation.
    insert_batch(&provider, id_value_rows(&schema, 0, 100)).await;
    assert_eq!(
        provider.cached_inlined_row_count(),
        100,
        "precondition: A is inlined"
    );
    let read_a = provider.read_inlined_batches().await.expect("read A");
    assert_eq!(read_a.iter().map(RecordBatch::num_rows).sum::<usize>(), 100);
    let view_of_a = provider.inlined_cache.load_full();

    // B: inline, acknowledged, a newer generation.
    insert_batch(&provider, id_value_rows(&schema, 100, 100)).await;
    assert_eq!(
        provider.cached_inlined_row_count(),
        200,
        "precondition: B is inlined"
    );

    // A reader that built its view before B stores it after the flush populated the
    // cache for B, before the flush takes the rows to write.
    let cache = Arc::clone(&provider.inlined_cache);
    *provider.test_after_inline_populate_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            cache.store(view_of_a);
        })
    }));
    provider
        .checkpoint_inlined_data()
        .await
        .expect("flush the inline rows to a file");
    assert_eq!(
        provider.cached_inlined_row_count(),
        0,
        "the flush emptied the inline tier"
    );

    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(
        scan_sorted_ids(&provider).await,
        expected,
        "every acknowledged row, scanned"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        expected,
        "every acknowledged row, after a restart"
    );
}

/// Build a batch with pseudo-random high-entropy strings sized to survive Zstd
/// compression at roughly `rows * bytes_per_row * 0.75` bytes on disk.
fn high_entropy_rows(
    schema: &SchemaRef,
    start: i64,
    rows: i64,
    bytes_per_row: usize,
) -> RecordBatch {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let ids: Vec<i64> = (start..start + rows).collect();
    let values: Vec<String> = ids
        .iter()
        .map(|&id| {
            let mut state = u64::from_ne_bytes(id.to_ne_bytes())
                .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                ^ 0xA076_1D64_78BD_642F;
            let mut out = String::with_capacity(bytes_per_row);
            while out.len() < bytes_per_row {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                let mut v = state;
                for _ in 0..10 {
                    if out.len() == bytes_per_row {
                        break;
                    }
                    let idx = usize::try_from(v & 63).unwrap_or(0);
                    out.push(char::from(ALPHABET[idx]));
                    v >>= 6;
                }
            }
            out
        })
        .collect();
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(values)),
        ],
    )
    .expect("high-entropy batch")
}

/// Settled files (`size >= mid_max_bytes`) left unpicked by a subset compaction
/// and newly written compaction outputs do not credit `new_files_since_last_compaction`.
#[tokio::test]
async fn subset_compaction_excludes_settled_unpicked_files_from_trigger_credit() {
    const NAME: &str = "subset_excludes_settled_credit";
    let schema = id_value_schema();
    let ctx = SessionContext::new();
    let config = VortexConfig {
        target_vortex_file_size_mb: 1,
        ..four_file_count_trigger()
    };
    let (provider, _temp_dir) = create_cayenne_table_with_config(
        NAME,
        Arc::clone(&schema),
        config,
        Vec::new(),
        ctx.runtime_env(),
    )
    .await;
    provider
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);

    // Two small files plus five settled files (`>= 1 MiB` each even under Zstd).
    insert_batch(&provider, id_value_rows(&schema, 0, 50)).await;
    insert_batch(&provider, id_value_rows(&schema, 50, 50)).await;
    for i in 0_i64..5 {
        insert_batch(
            &provider,
            high_entropy_rows(&schema, 10_000 + i * 6_000, 6_000, 320),
        )
        .await;
    }

    let listed = list_current(&provider).await;
    assert_eq!(
        listed.files.len(),
        7,
        "fixture: two small + five settled files"
    );
    let target_bytes =
        u64::try_from(provider.context.target_file_size_bytes()).expect("target bytes fit in u64");
    let tiers =
        crate::provider::compaction::CompactionTiers::from_target_file_size_bytes(target_bytes);
    let mut small_files: Vec<(String, u64)> = listed
        .files
        .iter()
        .filter(|(_, size)| crate::provider::compaction::Tier::classify(*size, &tiers).is_some())
        .cloned()
        .collect();
    let settled_count = listed.files.len() - small_files.len();
    assert_eq!(
        settled_count, 5,
        "fixture: five files must exceed mid_max_bytes"
    );
    assert_eq!(small_files.len(), 2, "fixture: two files must be small");
    small_files.sort_by_key(|(_, size)| *size);

    let candidate = CompactionCandidate {
        tier: crate::provider::compaction::Tier::Small,
        paths: small_files.iter().map(|(path, _)| path.as_str()).collect(),
        total_bytes: small_files.iter().map(|(_, size)| *size).sum(),
    };
    assert!(
        provider
            .rewrite_current_snapshot_small_file_subset(
                &candidate,
                &listed.files,
                &listed.snapshot_id,
                listed.generation,
                listed.credits,
            )
            .await
            .expect("subset rewrite runs"),
        "subset rewrite commits"
    );
    assert_eq!(
        provider
            .new_files_since_last_compaction
            .load(Ordering::Relaxed),
        0,
        "neither settled unpicked files nor the newly written merged output are credited"
    );
}

/// Unpicked compaction-eligible (`Small` or `Mid`) files stay credited on
/// `new_files_since_last_compaction`, while settled unpicked files and newly
/// written compaction outputs are excluded.
#[tokio::test]
async fn subset_compaction_retains_unpicked_compaction_eligible_files() {
    const NAME: &str = "subset_retains_unpicked_mid";
    let schema = id_value_schema();
    let ctx = SessionContext::new();
    let config = VortexConfig {
        target_vortex_file_size_mb: 1,
        ..four_file_count_trigger()
    };
    let (provider, _temp_dir) = create_cayenne_table_with_config(
        NAME,
        Arc::clone(&schema),
        config,
        Vec::new(),
        ctx.runtime_env(),
    )
    .await;
    provider
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);

    // 3 Mid files (~400-600 KiB each), 4 Small files (~100 KiB each -> merge into 1 Mid),
    // plus 2 settled files (`>= 1 MiB` each).
    for i in 0_i64..3 {
        insert_batch(&provider, high_entropy_rows(&schema, i * 2_000, 2_000, 320)).await;
    }
    for i in 0_i64..4 {
        insert_batch(
            &provider,
            high_entropy_rows(&schema, 20_000 + i * 500, 500, 320),
        )
        .await;
    }
    for i in 0_i64..2 {
        insert_batch(
            &provider,
            high_entropy_rows(&schema, 40_000 + i * 6_000, 6_000, 320),
        )
        .await;
    }

    let listed = list_current(&provider).await;
    assert_eq!(
        listed.files.len(),
        9,
        "fixture: 3 Mid + 4 Small + 2 settled"
    );
    let target_bytes =
        u64::try_from(provider.context.target_file_size_bytes()).expect("target bytes fit in u64");
    let tiers =
        crate::provider::compaction::CompactionTiers::from_target_file_size_bytes(target_bytes);
    let mut small_files: Vec<(String, u64)> = listed
        .files
        .iter()
        .filter(|(_, size)| {
            crate::provider::compaction::Tier::classify(*size, &tiers)
                == Some(crate::provider::compaction::Tier::Small)
        })
        .cloned()
        .collect();
    let mid_count = listed
        .files
        .iter()
        .filter(|(_, size)| {
            crate::provider::compaction::Tier::classify(*size, &tiers)
                == Some(crate::provider::compaction::Tier::Mid)
        })
        .count();
    let settled_count = listed.files.len() - small_files.len() - mid_count;
    assert_eq!(mid_count, 3, "fixture: 3 Mid files");
    assert_eq!(small_files.len(), 4, "fixture: 4 Small files");
    assert_eq!(settled_count, 2, "fixture: 2 settled files");
    small_files.sort_by_key(|(_, size)| *size);

    let candidate = CompactionCandidate {
        tier: crate::provider::compaction::Tier::Small,
        paths: small_files.iter().map(|(path, _)| path.as_str()).collect(),
        total_bytes: small_files.iter().map(|(_, size)| *size).sum(),
    };
    assert!(
        provider
            .rewrite_current_snapshot_small_file_subset(
                &candidate,
                &listed.files,
                &listed.snapshot_id,
                listed.generation,
                listed.credits,
            )
            .await
            .expect("subset rewrite runs"),
        "subset rewrite commits"
    );
    assert_eq!(
        provider
            .new_files_since_last_compaction
            .load(Ordering::Relaxed),
        3,
        "only the 3 unpicked Mid files stay credited (excluding the 2 settled files and the newly written output)"
    );
}

/// A table whose catalog does not record its files' rows (the `SQLite` metastore)
/// merges a pass as one group even when groups are asked for, since no row check
/// could prove the groups' merges complete: eight files of 50 rows become one
/// file, every row the picked files hold less the deleted ones is visible exactly
/// once, now and after a reopen, and the pass retires the deletes it applied.
async fn ungrouped_subset_rewrite_keeps_every_row_once(name: &str, sort_columns: Vec<String>) {
    let schema = id_value_schema();
    let ctx = SessionContext::new();
    let (provider, _temp_dir) = create_cayenne_table_with_config(
        name,
        Arc::clone(&schema),
        VortexConfig {
            sort_columns,
            ..one_file_per_append()
        },
        Vec::new(),
        ctx.runtime_env(),
    )
    .await;
    for i in 0..8 {
        insert_batch(&provider, id_value_rows(&schema, i * 50, 50)).await;
    }
    delete_ids(&provider, &ctx, 10, 20).await;
    delete_ids(&provider, &ctx, 230, 240).await;
    let listed = list_current(&provider).await;
    assert_eq!(listed.files.len(), 8, "fixture: one file per append");
    assert_eq!(
        position_vectors(&provider),
        2,
        "fixture: two files hold deletes"
    );

    provider.test_merge_groups.store(3, Ordering::Release);
    assert!(
        rewrite_subset(&provider, &whole_set(&listed.files), &listed).await,
        "the grouped pass commits"
    );

    let expected = live_ids(&[0..10, 20..230, 240..400]);
    assert_eq!(scan_sorted_ids(&provider).await, expected);
    assert_eq!(
        list_current(&provider).await.files.len(),
        1,
        "the pass merged as one group"
    );
    assert_eq!(
        position_vectors(&provider),
        0,
        "the pass retired the deletes it applied"
    );
    assert_eq!(ids_after_reopen(&provider, name).await, expected);
}

#[tokio::test]
async fn a_pass_without_recorded_rows_stays_one_group() {
    ungrouped_subset_rewrite_keeps_every_row_once("ungrouped_pass_unsorted", Vec::new()).await;
}

#[tokio::test]
async fn a_pass_of_sorted_runs_without_recorded_rows_stays_one_group() {
    ungrouped_subset_rewrite_keeps_every_row_once(
        "ungrouped_pass_sorted",
        vec!["value".to_string()],
    )
    .await;
}

/// A table with no primary key whose data and metastore are in the object-native
/// location of an in-memory store, as a placed dataset's are, so its subset
/// rewrite reads the row counts its catalog records for the picked files.
struct PlacedTable {
    provider: CayenneTableProvider,
    bucket: Arc<dyn ObjectStore>,
    data_url: String,
}

async fn open_placed_catalog(
    bucket: &Arc<dyn ObjectStore>,
) -> crate::metastore::object_native::ObjectNativeCatalog {
    let catalog = crate::metastore::object_native::ObjectNativeCatalog::open_or_create_at(
        Arc::clone(bucket),
        ObjectStorePath::from("state/cayenne/v1/catalog"),
        "s3://bucket/state/cayenne/v1",
    )
    .await
    .expect("open the object-native catalog");
    catalog.init().await.expect("init the catalog");
    catalog
}

impl PlacedTable {
    async fn create(name: &str, vortex_config: VortexConfig) -> Self {
        Self::with_schema(name, vortex_config, id_value_schema()).await
    }

    async fn with_schema(name: &str, vortex_config: VortexConfig, schema: SchemaRef) -> Self {
        Self::with_partition_key(name, vortex_config, schema, Vec::new()).await
    }

    async fn with_partition_key(
        name: &str,
        vortex_config: VortexConfig,
        schema: SchemaRef,
        key: Vec<PartitionKeyField>,
    ) -> Self {
        let bucket: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let catalog = open_placed_catalog(&bucket).await;
        let data_url = format!(
            "s3://bucket/{}/{}/data",
            catalog.datasets_prefix(),
            crate::metastore::object_native::new_dataset_folder(name)
        );
        let ctx = SessionContext::new();
        let provider = CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
            .with_partition_key(key)
            .with_object_store(crate::metadata::ObjectStoreConfig {
                url: url::Url::parse(&data_url).expect("data url"),
                store: Arc::clone(&bucket),
            })
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema,
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config,
            })
            .await
            .expect("create the placed table");
        assert!(
            provider.data_in_object_native_location(),
            "precondition: the table is placed"
        );
        Self {
            data_url: provider.table_path_str().to_string(),
            provider,
            bucket,
        }
    }

    /// Every object under the table's data folder in its store.
    async fn data_objects(&self) -> std::collections::BTreeSet<String> {
        use futures::TryStreamExt;
        let prefix = ObjectStorePath::from(
            self.data_url
                .strip_prefix("s3://bucket/")
                .expect("the data url is in the bucket"),
        );
        self.bucket
            .list(Some(&prefix))
            .map_ok(|meta| meta.location.to_string())
            .try_collect()
            .await
            .expect("list the data folder")
    }

    /// The ids the table holds once reopened from a fresh catalog on its store, as
    /// after a restart.
    async fn ids_after_reopen(&self, name: &str) -> Vec<i64> {
        self.provider.quiesce().await;
        let ctx = SessionContext::new();
        let reopened = CayenneTableProviderBuilder::new(
            Arc::new(open_placed_catalog(&self.bucket).await),
            ctx.runtime_env(),
        )
        .with_object_store(crate::metadata::ObjectStoreConfig {
            url: url::Url::parse(&self.data_url).expect("data url"),
            store: Arc::clone(&self.bucket),
        })
        .open(name)
        .await
        .expect("reopen the placed table");
        scan_sorted_ids(&reopened).await
    }
}

/// Pause a subset rewrite after it has read the oldest file, then expire it.
/// Queue a flush, scan and late append between the delete's commit and publish.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn time_retention_during_a_rewrite_preserves_late_rows_and_retries() {
    use arrow::array::AsArray;
    const NAME: &str = "timed_rewrite";
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "EventTime",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
    ]));
    let placed = PlacedTable::with_schema(
        NAME,
        VortexConfig {
            inline_max_rows: 2,
            compaction_trigger_files: 1_000,
            compaction_background_interval_ms: 0,
            ..VortexConfig::default()
        },
        Arc::clone(&schema),
    )
    .await;
    let provider = &placed.provider;
    let rows = |start: i64, times: Vec<i64>| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values((start..).take(times.len()))),
                Arc::new(TimestampNanosecondArray::from(times)),
            ],
        )
        .expect("timestamped rows")
    };
    for (start, time) in [(0, 1), (4, 2), (8, 3)] {
        insert_batch(provider, rows(start, vec![time; 4])).await;
    }
    insert_batch(provider, rows(12, vec![1, 2])).await;
    provider.flush_pending_maintenance().await.expect("settled");
    let listed = list_current(provider).await;
    assert_eq!(listed.files.len(), 3);
    assert_eq!(provider.cached_inlined_row_count(), 2);

    let mut expiry = provider.clone_for_write();
    expiry.time_retention_filter_builder = Some(
        crate::TimeRetentionFilterBuilder::try_new("EventTime", u64::MAX, &schema)
            .expect("retention"),
    );
    let (committed, wait) = tokio::sync::oneshot::channel();
    let (publish, resume) = tokio::sync::oneshot::channel();
    *provider.test_after_delete_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            committed.send(()).expect("start overlap");
            resume.await.expect("publish");
        })
    }));
    during_the_next_encode(provider, async move {
        let ctx = SessionContext::new();
        let cutoff = datafusion_expr::lit(ScalarValue::TimestampNanosecond(Some(2), None));
        let plan = expiry
            .delete_from(
                &ctx.state(),
                vec![datafusion_expr::ident("EventTime").lt(cutoff)],
            )
            .await
            .expect("delete plan");
        let output = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .expect("delete");
        assert_eq!(
            output[0]
                .column(0)
                .as_primitive::<arrow::datatypes::UInt64Type>()
                .value(0),
            5,
            "ids 0..4 and inline id 12"
        );
    });
    let overlap = async {
        wait.await.expect("delete committed");
        let flush = async {
            let _guard = provider.write_lock().lock().await;
            provider.checkpoint_inlined_data().await.expect("flush")
        };
        let late = insert_batch(provider, rows(14, vec![1, 2]));
        let concurrent = async { tokio::join!(biased; flush, scan_sorted_ids(provider), late) };
        tokio::pin!(concurrent);
        assert!(futures::poll!(&mut concurrent).is_pending());
        publish.send(()).expect("release the delete");
        concurrent.await
    };
    let pick = whole_set(&listed.files);
    let (published, (flushed, seen, ())) = tokio::time::timeout(Duration::from_secs(60), async {
        tokio::join!(rewrite_subset(provider, &pick, &listed), overlap)
    })
    .await
    .expect("all operations finish");
    assert!(!published, "the picked file is no longer in the snapshot");
    assert_eq!(flushed, 1, "only inline id 13 survived the delete");
    let expected = live_ids(&[4..12, 13..16]);
    assert!(
        seen == (0..14).collect::<Vec<_>>()
            || seen == live_ids(&[4..12, 13..14])
            || seen == expected,
        "scan saw {seen:?}"
    );
    assert_eq!(scan_sorted_ids(provider).await, expected);
    let retry = list_current(provider).await;
    assert!(
        rewrite_subset(provider, &whole_set(&retry.files), &retry).await,
        "a fresh pick commits"
    );
    assert_eq!(scan_sorted_ids(provider).await, expected);
    assert_eq!(placed.ids_after_reopen(NAME).await, expected);
}

/// Eight placed files of 50 rows, ids `0..400`, with ids `10..20` and `230..240`
/// position-deleted, listed for a pass over all of them.
async fn placed_grouped_fixture(name: &str, sort_columns: Vec<String>) -> (PlacedTable, Listed) {
    let placed = PlacedTable::create(
        name,
        VortexConfig {
            sort_columns,
            ..one_file_per_append()
        },
    )
    .await;
    let provider = &placed.provider;
    let schema = id_value_schema();
    let ctx = SessionContext::new();
    for i in 0..8 {
        insert_batch(provider, id_value_rows(&schema, i * 50, 50)).await;
    }
    delete_ids(provider, &ctx, 10, 20).await;
    delete_ids(provider, &ctx, 230, 240).await;
    // Each write's statistics are stored in the background, as an object of their own.
    provider
        .drain_in_flight_maintenance()
        .await
        .expect("the writes' background maintenance");
    let listed = list_current(provider).await;
    assert_eq!(listed.files.len(), 8, "fixture: one file per append");
    assert_eq!(
        position_vectors(provider),
        2,
        "fixture: two files hold deletes"
    );
    (placed, listed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn last_merge_single_file_preserves_write_encoding() {
    use crate::provider::delta_encoding::WritePolicy;

    let placed = PlacedTable::create("single_file_encoding", one_file_per_append()).await;
    let batch = RecordBatch::try_new(
        id_value_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(0..4096)),
            Arc::new(StringArray::from_iter_values(
                ["east", "west"].into_iter().cycle().take(4096),
            )),
        ],
    )
    .expect("ordered ids and a repeating string column");
    let write = async |policy: WritePolicy| {
        let before = placed.data_objects().await;
        let stream = RecordBatchStreamAdapter::new(
            batch.schema(),
            futures::stream::iter([Ok(batch.clone())]),
        );
        let (rows, _, _) = placed
            .provider
            .write_to_snapshot(
                Box::pin(stream),
                256 * 1024 * 1024,
                &uuid::Uuid::now_v7().to_string(),
                1,
                None,
                policy,
            )
            .await
            .expect("write one batch");
        assert_eq!(rows, 4096);
        let after = placed.data_objects().await;
        let paths = after.difference(&before).collect::<Vec<_>>();
        assert_eq!(paths.len(), 1);
        placed
            .bucket
            .get(&ObjectStorePath::from(paths[0].as_str()))
            .await
            .expect("read the output file")
            .bytes()
            .await
            .expect("read the encoded bytes")
    };

    // Cover both the default maintenance format and light encoding with a dictionary.
    for policy in [WritePolicy::MAINTENANCE_SERIAL, WritePolicy::DELTA] {
        let normal = write(policy).await;
        let single = write(WritePolicy {
            single_file: true,
            ..policy
        })
        .await;
        assert!(!normal.is_empty());
        assert_eq!(normal.len(), single.len(), "{policy:?}");
        assert!(normal == single, "encoded bytes differ for {policy:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn last_merge_persists_four_disjoint_sorted_ranges() {
    const NAME: &str = "wide_sorted_ranges";
    const ROWS: i64 = 81_920;
    let schema = Arc::new(Schema::new(vec![
        Field::new("TenantId", DataType::Int64, false),
        Field::new("Value", DataType::Int64, false),
    ]));
    let placed = PlacedTable::with_schema(
        NAME,
        VortexConfig {
            sort_columns: vec!["TenantId".to_string()],
            // Mid files are themselves maintenance outputs, encoded at full level.
            delta_encoding: crate::metadata::DeltaEncoding::Level(
                crate::metadata::DELTA_ENCODING_FULL_LEVEL,
            ),
            ..one_file_per_append()
        },
        Arc::clone(&schema),
    )
    .await;
    let provider = &placed.provider;
    // Every input spans all four ranges. A high-entropy payload keeps
    // file sizes proportional to rows even after sorting.
    for run in 0..10 {
        let ids = (run..ROWS).step_by(10);
        let values = ids.clone().map(|id| {
            let hash = hash_index::hash_key_128(&id.to_le_bytes()).to_le_bytes();
            i64::from_le_bytes(hash[..8].try_into().expect("low half"))
        });
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(ids)),
                Arc::new(Int64Array::from_iter_values(values)),
            ],
        )
        .expect("interleaved run");
        insert_batch(provider, batch).await;
    }
    let listed = list_current(provider).await;
    assert_eq!(listed.files.len(), 10);
    let mut pick = whole_set(&listed.files);
    pick.tier = crate::provider::compaction::Tier::Mid;
    let target = i64::try_from(pick.total_bytes.div_ceil(4)).expect("fixture size");
    provider.context.set_compaction_picker(4, target);
    provider
        .context
        .test_wide_last_merge
        .store(true, Ordering::Relaxed);
    provider.test_merge_groups.store(2, Ordering::Release);
    assert!(rewrite_subset(provider, &pick, &listed).await);
    assert_eq!(
        provider.test_last_merge_group_count.load(Ordering::Acquire),
        1
    );
    let files = provider
        .catalog()
        .get_snapshot_files(provider.table_id(), &provider.get_current_snapshot_id())
        .await
        .expect("merged files");
    assert_eq!(
        files.len(),
        4,
        "target {target}, inputs {:?}, outputs {:?}",
        listed.files,
        files.iter().map(|f| f.file_size_bytes).collect::<Vec<_>>()
    );
    let mut ranges = Vec::new();
    for file in files {
        assert_eq!(file.row_count, ROWS / 4);
        assert!(file.file_size_bytes >= target * 3 / 4);
        let stats = file.recorded_statistics.expect("recorded bounds");
        let restored = crate::stats::restore_persisted_statistics(&stats.blob, &schema, stats.rows)
            .expect("read bounds");
        let key = &restored.statistics.column_statistics[0];
        let (Some(ScalarValue::Int64(Some(min))), Some(ScalarValue::Int64(Some(max)))) =
            (key.min_value.get_value(), key.max_value.get_value())
        else {
            panic!("missing tenant bounds")
        };
        ranges.push((*min, *max));
    }
    ranges.sort_unstable();
    assert_eq!(
        ranges,
        [
            (0, 20_479),
            (20_480, 40_959),
            (40_960, 61_439),
            (61_440, 81_919)
        ]
    );
    assert_eq!(
        placed.ids_after_reopen(NAME).await,
        (0..ROWS).collect::<Vec<_>>()
    );
}

/// On a placed table, whose catalog records each picked file's rows, a grouped
/// pass's groups together write exactly the rows no delete hides, so the pass
/// passes its row check and commits: every live row once, now and after a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grouped_pass_on_a_placed_table_accounts_for_every_row() {
    placed_grouped_pass_accounts_for_every_row("placed_grouped_pass", Vec::new()).await;
}

/// Sorted runs merge group by group, each group's merge a sorted run, with the
/// same row accounting.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grouped_pass_of_sorted_runs_on_a_placed_table_accounts_for_every_row() {
    placed_grouped_pass_accounts_for_every_row(
        "placed_grouped_pass_sorted",
        vec!["value".to_string()],
    )
    .await;
}

async fn placed_grouped_pass_accounts_for_every_row(name: &str, sort_columns: Vec<String>) {
    let (placed, listed) = placed_grouped_fixture(name, sort_columns).await;
    let provider = &placed.provider;

    provider.test_merge_groups.store(3, Ordering::Release);
    assert!(
        rewrite_subset(provider, &whole_set(&listed.files), &listed).await,
        "the grouped pass commits"
    );

    let expected = live_ids(&[0..10, 20..230, 240..400]);
    assert_eq!(scan_sorted_ids(provider).await, expected);
    assert_eq!(
        list_current(provider).await.files.len(),
        3,
        "each of the three groups wrote its own file"
    );
    assert_eq!(
        position_vectors(provider),
        0,
        "the pass retired the deletes it applied"
    );
    assert_eq!(placed.ids_after_reopen(name).await, expected);
}

/// A grouped pass whose last group writes nothing, as a lost group would, writes
/// fewer rows than its picked files hold less their deletes: the pass refuses to
/// commit, names every count, and leaves the table's files, deletes and rows as
/// they were, now and after a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grouped_pass_missing_a_group_is_not_committed() {
    const NAME: &str = "placed_grouped_pass_missing_group";
    let (placed, listed) = placed_grouped_fixture(NAME, Vec::new()).await;
    let provider = &placed.provider;

    // Eight files of equal size in three groups: files 0..3, 3..6 and 6..8. The
    // last holds ids 300..400, none deleted, so the other two write 400 - 20 - 100.
    provider.test_merge_groups.store(3, Ordering::Release);
    provider
        .test_drop_last_merge_group
        .store(true, Ordering::Release);
    let objects_before = placed.data_objects().await;
    let refused = provider
        .rewrite_current_snapshot_small_file_subset(
            &whole_set(&listed.files),
            &listed.files,
            &listed.snapshot_id,
            listed.generation,
            listed.credits,
        )
        .await;
    let message = match refused {
        Err(Error::Internal { message, .. }) => message,
        other => panic!("the pass must refuse with the row check's error, got {other:?}"),
    };
    assert_eq!(message, subset_rewrite_row_count_mismatch(280, 400, 20, 0));
    // The groups that ran wrote their files before the check; the refusal deletes them.
    assert_eq!(
        placed.data_objects().await,
        objects_before,
        "the refused pass leaves no file of its own and removes none of the table's"
    );

    let after = list_current(provider).await;
    assert_eq!(
        (after.snapshot_id.as_str(), after.files.clone()),
        (listed.snapshot_id.as_str(), listed.files.clone()),
        "the table keeps the snapshot and files it had"
    );
    assert_eq!(position_vectors(provider), 2, "the deletes stay");
    let expected = live_ids(&[0..10, 20..230, 240..400]);
    assert_eq!(scan_sorted_ids(provider).await, expected);
    assert_eq!(placed.ids_after_reopen(NAME).await, expected);
}

/// A placed table's catalog records 0 rows for a file whose footer statistics
/// its writer could not compute, though the file holds rows. A pass over such a
/// file cannot check its rows, so it is neither refused nor split: asked for
/// groups, it merges as one, and every row of the picked files is there once,
/// now and after a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pass_over_a_file_of_unknown_rows_merges_as_one_group() {
    const NAME: &str = "placed_unknown_row_count";
    let placed = PlacedTable::create(NAME, one_file_per_append()).await;
    let provider = &placed.provider;
    let schema = id_value_schema();
    for i in 0..4 {
        insert_batch(provider, id_value_rows(&schema, i * 50, 50)).await;
    }
    provider
        .test_skip_file_statistics
        .store(true, Ordering::Release);
    for i in 4..8 {
        insert_batch(provider, id_value_rows(&schema, i * 50, 50)).await;
    }
    provider
        .test_skip_file_statistics
        .store(false, Ordering::Release);
    let listed = list_current(provider).await;
    let recorded: Vec<i64> = provider
        .catalog()
        .get_snapshot_files(provider.table_id(), &listed.snapshot_id)
        .await
        .expect("the snapshot's manifest")
        .into_iter()
        .map(|file| file.row_count)
        .collect();
    let mut sorted = recorded.clone();
    sorted.sort_unstable();
    assert_eq!(
        (listed.files.len(), sorted),
        (8, vec![0, 0, 0, 0, 50, 50, 50, 50]),
        "fixture: eight files, four recorded without their rows: {recorded:?}"
    );

    provider.test_merge_groups.store(3, Ordering::Release);
    assert!(
        rewrite_subset(provider, &whole_set(&listed.files), &listed).await,
        "the pass commits"
    );

    let expected: Vec<i64> = (0..400).collect();
    assert_eq!(scan_sorted_ids(provider).await, expected);
    assert_eq!(
        list_current(provider).await.files.len(),
        1,
        "the pass merged as one group"
    );
    assert_eq!(placed.ids_after_reopen(NAME).await, expected);
}

/// Planning a split pass's merge groups can fail where planning the whole pick
/// would not, for a plan only the narrower groups cannot build. The pass then
/// merges as one group, as it would unsplit, rather than failing: every row of
/// the picked files is there once, now and after a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pass_whose_merge_groups_fail_to_plan_merges_as_one_group() {
    const NAME: &str = "placed_group_planning_fails";
    let placed = PlacedTable::create(NAME, one_file_per_append()).await;
    let provider = &placed.provider;
    let schema = id_value_schema();
    for i in 0..8 {
        insert_batch(provider, id_value_rows(&schema, i * 50, 50)).await;
    }
    let listed = list_current(provider).await;
    assert_eq!(listed.files.len(), 8, "fixture: eight files");

    provider.test_merge_groups.store(3, Ordering::Release);
    provider
        .test_fail_merge_group_planning
        .store(true, Ordering::Release);
    assert!(
        rewrite_subset(provider, &whole_set(&listed.files), &listed).await,
        "the pass commits"
    );

    assert_eq!(
        (
            provider
                .test_fail_merge_group_planning
                .load(Ordering::Acquire),
            provider.test_last_merge_group_count.load(Ordering::Acquire),
        ),
        (false, 1),
        "the pass split its pick, its groups' planning failed, and it merged as one group"
    );

    let expected: Vec<i64> = (0..400).collect();
    assert_eq!(scan_sorted_ids(provider).await, expected);
    assert_eq!(
        list_current(provider).await.files.len(),
        1,
        "the pass merged as one group"
    );
    assert_eq!(placed.ids_after_reopen(NAME).await, expected);
}

/// A table with no primary key in the object-native location over a store that
/// injects faults, with four files of 100 rows each (ids 0..400), whose catalog
/// commits each record once, so a commit's first answer is its outcome.
struct InPlaceFixture {
    faults: Arc<object_store_sim::fault::FaultStore>,
    bucket: Arc<dyn ObjectStore>,
    name: &'static str,
    data_url: String,
    provider: CayenneTableProvider,
    ctx: SessionContext,
}

impl InPlaceFixture {
    async fn new(name: &'static str) -> Self {
        use crate::metastore::object_native::{NativeCatalogConfig, ObjectNativeCatalog};
        let faults = Arc::new(object_store_sim::fault::FaultStore::new(Arc::new(
            object_store::memory::InMemory::new(),
        )
            as Arc<dyn ObjectStore>));
        let bucket: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
            Arc::clone(&bucket),
            ObjectStorePath::from("state/cayenne/v1/catalog"),
            "s3://bucket/state/cayenne/v1",
            NativeCatalogConfig {
                publish_attempts: 0,
                ..NativeCatalogConfig::default()
            },
        )
        .await
        .expect("open the object-native catalog");
        catalog.init().await.expect("init the catalog");
        let data_url = format!(
            "s3://bucket/{}/{}/data",
            catalog.datasets_prefix(),
            crate::metastore::object_native::new_dataset_folder(name)
        );
        let schema = id_value_schema();
        let ctx = SessionContext::new();
        let provider = CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
            .with_object_store(PlacedFourFiles::store_config(&bucket, &data_url))
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema: Arc::clone(&schema),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config: four_file_count_trigger(),
            })
            .await
            .expect("create the placed table");
        assert!(
            provider.data_in_object_native_location(),
            "precondition: the table is placed"
        );
        provider
            .post_write_compaction_state
            .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
        for i in 0..4 {
            insert_batch(&provider, id_value_rows(&schema, i * 100, 100)).await;
        }
        provider
            .flush_pending_maintenance()
            .await
            .expect("the writes' post-write maintenance");
        Self {
            faults,
            bucket,
            name,
            data_url: provider.table_path_str().to_string(),
            provider,
            ctx,
        }
    }

    /// The names the current snapshot's manifest holds.
    async fn named(&self) -> BTreeSet<String> {
        let current = self.provider.get_current_snapshot_id();
        self.provider
            .catalog()
            .get_snapshot_files(self.provider.table_id(), &current)
            .await
            .expect("the current snapshot's manifest")
            .into_iter()
            .map(|file| file.file_path)
            .collect()
    }

    /// Every data object under the table's directory, by file name. The table
    /// always holds rows, so an empty listing means the prefix is wrong.
    async fn data_objects(&self) -> BTreeSet<String> {
        use futures::TryStreamExt as _;
        let path = url::Url::parse(&self.data_url)
            .expect("data url")
            .path()
            .trim_matches('/')
            .to_string();
        let prefix = ObjectStorePath::from(format!("{path}/{}", self.provider.table_id()));
        let objects = self
            .bucket
            .list(Some(&prefix))
            .map_ok(|meta| meta.location.filename().unwrap_or_default().to_string())
            .try_collect::<BTreeSet<String>>()
            .await
            .expect("list the table's objects")
            .into_iter()
            .filter(|name| name.ends_with(".vortex"))
            .collect::<BTreeSet<String>>();
        assert!(!objects.is_empty(), "no data object under {prefix}");
        objects
    }

    async fn reopened_ids(&self) -> Vec<i64> {
        self.provider
            .post_write_compaction_state
            .store(super::super::COALESCED_TASK_IDLE, Ordering::Release);
        self.provider.quiesce().await;
        let ctx = SessionContext::new();
        let reopened = CayenneTableProviderBuilder::new(
            Arc::new(PlacedFourFiles::open_catalog(&self.bucket).await),
            ctx.runtime_env(),
        )
        .with_object_store(PlacedFourFiles::store_config(&self.bucket, &self.data_url))
        .open(self.name)
        .await
        .expect("reopen the placed table");
        scan_sorted_ids(&reopened).await
    }
}

fn is_head(path: &ObjectStorePath) -> bool {
    path.as_ref().ends_with("/head")
}

/// A compaction committed in place whose record lands but whose answer is lost,
/// with the log writer's own read of the head failing too, reads back from the
/// recovered log that it landed: it publishes its outputs in place of its
/// inputs, keeps the snapshot, and every row is there once, now and after a
/// reopen. The table does not refuse work.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compaction_in_place_whose_answer_is_lost_reads_back_that_it_landed() {
    use object_store_sim::Op;
    use object_store_sim::fault::Fault;
    let fixture = InPlaceFixture::new("in_place_answer_lost").await;
    let provider = &fixture.provider;
    let listed = list_current(provider).await;
    assert_eq!(listed.files.len(), 4, "fixture: one file per append");
    let candidate = subset_candidate_of_first_two(&listed.files);
    let picked: BTreeSet<String> = candidate.paths.iter().map(|p| (*p).to_string()).collect();
    let before = fixture.named().await;

    let seen = fixture.faults.log().len();
    fixture.faults.arm(Op::Cas, is_head, Fault::DropResponse);
    fixture.faults.arm(Op::Get, is_head, Fault::Fail);
    let committed = rewrite_subset(provider, &candidate, &listed).await;
    let lost_answer = fixture.faults.log()[seen..]
        .iter()
        .filter(|applied| applied.op == Op::Cas && is_head(&applied.path))
        .map(|applied| applied.result.is_ok())
        .next();
    let named = fixture.named().await;
    let added: BTreeSet<String> = named.difference(&before).cloned().collect();
    let objects = fixture.data_objects().await;
    assert_eq!(
        (
            committed,
            lost_answer,
            provider.get_current_snapshot_id() == listed.snapshot_id,
            picked.intersection(&named).count(),
            added.len(),
            added.is_subset(&objects),
            provider.refuses_work_until_reload(),
            scan_sorted_ids(provider).await,
        ),
        (
            true,
            Some(true),
            true,
            0,
            1,
            true,
            false,
            (0..400).collect()
        ),
        "committed, the record applied with its answer lost, the snapshot kept, the picked files named, outputs named, outputs stored, refusing work, rows"
    );
    assert_eq!(fixture.reopened_ids().await, (0..400).collect::<Vec<i64>>());
}

/// A compaction committed in place whose record the store refuses reads back
/// that it did not land, since the current snapshot still names every input: it
/// deletes the files it wrote, which no commit names, and the table keeps its
/// files and rows, now and after a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compaction_in_place_the_store_refused_deletes_only_its_outputs() {
    use object_store_sim::Op;
    use object_store_sim::fault::Fault;
    let fixture = InPlaceFixture::new("in_place_refused").await;
    let provider = &fixture.provider;
    let listed = list_current(provider).await;
    let candidate = subset_candidate_of_first_two(&listed.files);
    let named_before = fixture.named().await;
    let objects_before = fixture.data_objects().await;

    // The log's writer sends a record's head three times before it gives up:
    // refuse all three.
    for _ in 0..3 {
        fixture.faults.arm(Op::Cas, is_head, Fault::Fail);
    }
    let outcome = provider
        .rewrite_current_snapshot_small_file_subset(
            &candidate,
            &listed.files,
            &listed.snapshot_id,
            listed.generation,
            listed.credits,
        )
        .await;
    assert_eq!(
        (
            outcome.is_err(),
            fixture.named().await == named_before,
            fixture.data_objects().await == objects_before,
            scan_sorted_ids(provider).await,
        ),
        (true, true, true, (0..400).collect()),
        "failed ({outcome:?}), the manifest unchanged, no object left behind, rows"
    );
    assert_eq!(fixture.reopened_ids().await, (0..400).collect::<Vec<i64>>());
}

/// A protected snapshot published while a compaction in place encodes can
/// name a file under an input's path, so the pass gives up under writers
/// rather than retire the inputs' deletes table-wide: it commits nothing and
/// deletes only its outputs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_protected_snapshot_published_during_a_compaction_in_place_aborts_it() {
    let fixture = InPlaceFixture::new("in_place_protected").await;
    let provider = &fixture.provider;
    let listed = list_current(provider).await;
    let candidate = subset_candidate_of_first_two(&listed.files);
    let named_before = fixture.named().await;
    let objects_before = fixture.data_objects().await;
    let generation_before = provider.current_dir_generation.load(Ordering::Relaxed);
    assert!(
        provider.protected_snapshots.load().is_empty(),
        "fixture: no protected snapshot, so the pass is eligible"
    );

    let protected = Arc::clone(&provider.protected_snapshots);
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            protected.rcu(|current| {
                let mut map = (**current).clone();
                map.insert("published-during-encode".to_string(), 0);
                Arc::new(map)
            });
        })
    }));
    let outcome = provider
        .rewrite_current_snapshot_small_file_subset(
            &candidate,
            &listed.files,
            &listed.snapshot_id,
            listed.generation,
            listed.credits,
        )
        .await;
    assert!(
        provider.test_pre_rewrite_commit_hook.lock().is_none(),
        "the pass reached its commit"
    );
    assert_eq!(
        (
            outcome.as_ref().ok().copied(),
            fixture.named().await == named_before,
            fixture.data_objects().await == objects_before,
            provider.current_dir_generation.load(Ordering::Relaxed) == generation_before,
        ),
        (Some(false), true, true, true),
        "outcome ({outcome:?}), the manifest unchanged, only the inputs' objects, nothing published"
    );
    provider
        .protected_snapshots
        .store(Arc::new(std::collections::HashMap::new()));
    assert_eq!(
        scan_sorted_ids(provider).await,
        (0..400).collect::<Vec<i64>>()
    );
}

/// A scan between a compaction's commit in place and its publish lists the
/// committed manifest, which names the outputs and not the inputs, under the
/// position deletes in memory, which still name the inputs: it reads every live
/// row once. A delete of a row in a picked file before the pass committed is applied to
/// the merged rows and retired with the inputs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_between_a_compaction_in_place_and_its_publish_reads_every_row_once() {
    let fixture = InPlaceFixture::new("in_place_scan_gap").await;
    let provider = &fixture.provider;
    delete_ids(provider, &fixture.ctx, 10, 20).await;
    let listed = list_current(provider).await;
    let candidate = subset_candidate_of_first_two(&listed.files);
    let deletes_before = provider
        .catalog()
        .get_table_delete_files(provider.table_id())
        .await
        .expect("delete rows")
        .len();

    let scanner = provider.clone_for_write();
    let seen: Arc<ParkingMutex<Option<Vec<i64>>>> = Arc::default();
    let seen_in_hook = Arc::clone(&seen);
    *provider.test_in_place_committed_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            *seen_in_hook.lock() = Some(scan_sorted_ids(&scanner).await);
        })
    }));
    let committed = rewrite_subset(provider, &candidate, &listed).await;
    let live: Vec<i64> = (0..10).chain(20..400).collect();
    let deletes_after = provider
        .catalog()
        .get_table_delete_files(provider.table_id())
        .await
        .expect("delete rows")
        .len();
    let seen_rows = seen.lock().clone();
    assert_eq!(
        (
            committed,
            seen_rows,
            scan_sorted_ids(provider).await,
            deletes_before,
            deletes_after,
        ),
        (true, Some(live.clone()), live.clone(), 1, 0),
        "committed, rows a scan in the gap read, rows after, delete rows before and after"
    );
    assert_eq!(fixture.reopened_ids().await, live);
}

/// A delete of a row in a file a compaction picked, committed during its encode,
/// makes the pass abort before it commits: the merge did not apply it. A delete
/// in a file the pass left stays with that file, and the pass commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_during_a_compaction_in_place_aborts_it_only_on_a_picked_file() {
    for (name, first, committed) in [
        ("in_place_delete_picked", 10_i64, false),
        ("in_place_delete_unpicked", 310_i64, true),
    ] {
        let fixture = InPlaceFixture::new(name).await;
        let provider = &fixture.provider;
        let listed = list_current(provider).await;
        let candidate = subset_candidate_of_first_two(&listed.files);
        let named_before = fixture.named().await;
        let deleter = provider.clone_for_write();
        let ctx = fixture.ctx.clone();
        *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
            Box::pin(async move { delete_ids(&deleter, &ctx, first, first + 10).await })
        }));
        let outcome = rewrite_subset(provider, &candidate, &listed).await;
        let live: Vec<i64> = (0..first).chain(first + 10..400).collect();
        assert_eq!(
            (
                outcome,
                fixture.named().await == named_before,
                scan_sorted_ids(provider).await,
            ),
            (committed, !committed, live.clone()),
            "{name}: committed, the manifest unchanged, rows"
        );
        assert_eq!(
            fixture.reopened_ids().await,
            live,
            "{name}: rows after a reopen"
        );
    }
}

/// A compaction committed in place that another writer on the same catalog
/// overtakes, with a delete in a picked file after the pass's own checks and
/// before its record is buffered, changes nothing: the catalog answers that
/// the change was overtaken, the pass deletes the outputs it wrote and keeps
/// taking work, and the snapshot still names every input with the delete on
/// it. A pass retried from a reopened table then lands over the delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compaction_in_place_overtaken_by_another_writer_leaves_no_half() {
    let fixture = InPlaceFixture::new("in_place_overtaken").await;
    let provider = &fixture.provider;
    let listed = list_current(provider).await;
    let candidate = subset_candidate_of_first_two(&listed.files);
    let picked: BTreeSet<String> = candidate.paths.iter().map(|p| (*p).to_string()).collect();
    let named_before = fixture.named().await;
    let objects_before = fixture.data_objects().await;
    assert_eq!(objects_before.len(), 4, "fixture: one object per append");

    // A second writer on the same catalog, whose locks the pass does not hold.
    let other_ctx = SessionContext::new();
    let other =
        CayenneTableProviderBuilder::new(Arc::clone(provider.catalog()), other_ctx.runtime_env())
            .with_object_store(PlacedFourFiles::store_config(
                &fixture.bucket,
                &fixture.data_url,
            ))
            .open(fixture.name)
            .await
            .expect("open a second writer on the same catalog");
    other
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
    let deleter = other.clone_for_write();
    *provider.test_in_place_before_buffer_hook.lock() = Some(Box::new(move || {
        Box::pin(async move { delete_ids(&deleter, &other_ctx, 10, 20).await })
    }));
    let outcome = provider
        .rewrite_current_snapshot_small_file_subset(
            &candidate,
            &listed.files,
            &listed.snapshot_id,
            listed.generation,
            listed.credits,
        )
        .await;
    assert!(
        provider.test_in_place_before_buffer_hook.lock().is_none(),
        "the pass reached the point where it buffers its record"
    );
    let live: Vec<i64> = (0..10).chain(20..400).collect();
    assert_eq!(
        (
            outcome.as_ref().ok().copied(),
            fixture.named().await == named_before,
            fixture.data_objects().await == objects_before,
            provider.refuses_work_until_reload(),
        ),
        (Some(false), true, true, false),
        "outcome ({outcome:?}), the manifest unchanged, only the inputs' objects, refusing work"
    );
    drop(other);

    // The losing writer retries with the plan it can make: its pass merged
    // without the other writer's delete, so the delete rows its commit reads
    // from the catalog are ones its outputs lack. It gives the pass up with an
    // error that says so, and reads the deletes back, so its own scans then
    // drop the deleted rows.
    let listed = list_current(provider).await;
    let candidate = subset_candidate_of_first_two(&listed.files);
    let retried = provider
        .rewrite_current_snapshot_small_file_subset(
            &candidate,
            &listed.files,
            &listed.snapshot_id,
            listed.generation,
            listed.credits,
        )
        .await;
    assert_eq!(
        (
            retried
                .as_ref()
                .is_err_and(|error| error.to_string().contains("differed from its catalog")),
            fixture.named().await == named_before,
            fixture.data_objects().await == objects_before,
            provider.refuses_work_until_reload(),
            scan_sorted_ids(provider).await,
        ),
        (true, true, true, false, live.clone()),
        "the losing writer's retry ({retried:?}): the manifest unchanged, only the inputs' objects, refusing work, its rows"
    );
    assert_eq!(fixture.reopened_ids().await, live, "rows after a reopen");

    // The retry, from a table that reads the delete back.
    let ctx = SessionContext::new();
    let reopened = CayenneTableProviderBuilder::new(
        Arc::new(PlacedFourFiles::open_catalog(&fixture.bucket).await),
        ctx.runtime_env(),
    )
    .with_object_store(PlacedFourFiles::store_config(
        &fixture.bucket,
        &fixture.data_url,
    ))
    .open(fixture.name)
    .await
    .expect("reopen the placed table");
    reopened
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
    let listed = list_current(&reopened).await;
    let candidate = subset_candidate_of_first_two(&listed.files);
    assert_eq!(
        candidate
            .paths
            .iter()
            .map(|p| (*p).to_string())
            .collect::<BTreeSet<_>>(),
        picked,
        "the retry picks the same files"
    );
    assert!(
        rewrite_subset(&reopened, &candidate, &listed).await,
        "the retry lands"
    );
    let named: BTreeSet<String> = reopened
        .catalog()
        .get_snapshot_files(reopened.table_id(), &reopened.get_current_snapshot_id())
        .await
        .expect("the current snapshot's manifest")
        .into_iter()
        .map(|file| file.file_path)
        .collect();
    assert_eq!(
        (
            picked.intersection(&named).count(),
            named.len(),
            scan_sorted_ids(&reopened).await
        ),
        (0, 3, live),
        "picked files named, files named, rows"
    );
}

/// A compaction committed in place that wrote no file has no output to show its
/// record landed: when its commit fails, it reads back as not landed only while
/// the snapshot names every input. Inputs another writer removed, or a snapshot
/// the catalog no longer holds, leave the table reloading from its catalog
/// instead of retiring the inputs' deletes as if the pass had landed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compaction_in_place_that_wrote_no_file_lands_only_by_its_outputs() {
    let failure = crate::catalog::CatalogError::InvalidOperationNoSource {
        message: "the commit's answer was lost".to_string(),
    };
    // Each case on its own table, so one case's reload cannot answer for another's.
    for (case, name, remove_inputs, snapshot_known) in [
        (
            "every input named",
            "flat_in_place_no_output_named",
            false,
            true,
        ),
        (
            "inputs another writer removed",
            "flat_in_place_no_output_removed",
            true,
            true,
        ),
        (
            "a snapshot the catalog does not hold",
            "flat_in_place_no_output_unknown",
            false,
            false,
        ),
    ] {
        let placed = PlacedFourFiles::new(name).await;
        let provider = &placed.provider;
        let listed = list_current(provider).await;
        assert_eq!(
            listed.files.len(),
            4,
            "{case}: fixture: one file per append"
        );
        let candidate = subset_candidate_of_first_two(&listed.files);
        let inputs: Vec<String> = candidate.paths.iter().map(|p| (*p).to_string()).collect();
        if remove_inputs {
            // Another writer removes both inputs, writing nothing in their place.
            provider
                .catalog()
                .commit_replace_files(
                    provider.table_id(),
                    &listed.snapshot_id,
                    &inputs,
                    &[],
                    crate::catalog::SnapshotManifest {
                        files: &[],
                        full_text_runs: &[],
                        lookup_runs: &[],
                    },
                )
                .await
                .expect("the other writer removes the inputs");
        }
        let snapshot = if snapshot_known {
            listed.snapshot_id.as_str()
        } else {
            "no-such-snapshot"
        };
        let read_back = provider
            .replace_in_place_landed(snapshot, &inputs, &[], &failure)
            .await;
        let message = read_back.as_ref().err().map(ToString::to_string);
        let outcome_unknown = provider.publication_outcome_unknown.load(Ordering::Acquire);
        let observed = (
            read_back.as_ref().ok().copied(),
            matches!(read_back, Err(Error::IncompleteWrite { .. })),
            message.as_deref().is_some_and(|message| {
                message.contains("names 0 of the compaction's 0 outputs and 0 of its 2 inputs")
            }),
            outcome_unknown,
        );
        // Not landed while every input is named; otherwise undecided, naming
        // what the snapshot holds, with the table reloading.
        let expected = if remove_inputs || !snapshot_known {
            (None, true, true, true)
        } else {
            (Some(false), false, false, false)
        };
        assert_eq!(observed, expected, "{case}: {read_back:?}");
    }
}
