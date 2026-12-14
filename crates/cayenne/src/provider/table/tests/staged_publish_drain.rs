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

//! A pass that excludes writers (a full rewrite's capture, a live schema
//! evolution, a datalake promotion) first waits for the change-stream appends
//! staged before it to publish. An append into the current snapshot publishes
//! under `write_lock`, so that wait must not hold the lock: a wait that held it
//! would wait for a publish that cannot run until the wait times out, failing
//! the pass and holding every write to the table off meanwhile. Each test
//! stages such an append, starts a pass, publishes the append once the pass
//! waits for it, and requires the publish to complete well inside the wait's
//! timeout, the pass to succeed, and every row once.

use super::*;
use crate::metadata::{CdcDurability, DeletionMode};

/// How long a test waits for its pass to begin waiting for the staged append.
const PASS_START_TIMEOUT: Duration = Duration::from_secs(10);

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

fn rows(ids: std::ops::Range<i64>) -> RecordBatch {
    let ids: Vec<i64> = ids.collect();
    let values: Vec<i64> = ids.iter().map(|id| id * 2).collect();
    id_value_batch(schema(), &ids, &values)
}

/// The ids every test ends with: the seed's and the staged append's, from the
/// generated ranges, never from the table.
fn expected_ids() -> Vec<i64> {
    (0..200).chain(1_000..1_050).collect()
}

/// A table with a primary key, in a local catalog under `_dir`.
struct Table {
    provider: Arc<CayenneTableProvider>,
    _dir: tempfile::TempDir,
}

/// A table with a primary key whose change-stream appends stage and publish
/// later, seeded with ids 0..200 in four files and with its scheduled
/// compaction held off, so the passes a test runs are the only ones. With
/// `datalake`, it has a datalake tier that one warm file fills.
async fn seeded_table(name: &str, datalake: bool) -> Table {
    let dir = tempfile::tempdir().expect("temp dir created");
    let metadata_dir = dir.path().join("metadata");
    let datalake_dir = dir.path().join("datalake");
    std::fs::create_dir_all(&metadata_dir).expect("metadata dir created");
    std::fs::create_dir_all(&datalake_dir).expect("datalake dir created");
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
    let mut vortex_config = VortexConfig {
        deletion_mode: DeletionMode::Key,
        // The staged write, whose publish follows its staging.
        cdc_durability: CdcDurability::File,
        inline_max_rows: 0,
        inline_max_bytes: 0,
        inline_max_buffer_bytes: 0,
        compaction_background_interval_ms: 3_600_000,
        ..VortexConfig::default()
    };
    if datalake {
        vortex_config.cold_tier_location =
            Some(format!("file://{}", datalake_dir.to_string_lossy()));
        vortex_config.cold_tier_warm_max_files = 1;
        vortex_config.cold_tier_gc_interval_ms = 300_000;
        vortex_config.cold_tier_background_interval_ms = 3_600_000;
    }
    let ctx = SessionContext::new();
    let provider = Arc::new(
        CayenneTableProviderBuilder::new(catalog, ctx.runtime_env())
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema: schema(),
                primary_key: vec!["id".to_string()],
                on_conflict: None,
                base_path: dir.path().join("data").to_string_lossy().into_owned(),
                partition_column: None,
                vortex_config,
            })
            .await
            .expect("table created"),
    );
    provider
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
    }
    provider
        .flush_pending_maintenance()
        .await
        .expect("finish the seed writes' maintenance");
    Table {
        provider,
        _dir: dir,
    }
}

/// Stages a change-stream append of ids `1_000..1_050` into the current
/// snapshot and returns it unpublished.
async fn stage_append(provider: &CayenneTableProvider) -> CayenneCdcWrite {
    let ctx = SessionContext::new();
    let staged = provider
        .write_cdc_append_stream(single_batch_stream(rows(1_000..1_050)), &ctx.task_ctx())
        .await
        .expect("stage the append");
    assert!(
        staged
            .prepared_append
            .as_ref()
            .is_some_and(PreparedStagedAppend::publishes_into_current_snapshot),
        "premise: the append is staged and publishes into the current snapshot"
    );
    staged
}

/// Starts `pass`, publishes `staged` once the pass waits for it, and returns
/// the pass's outcome. Requires the publish to complete well inside the
/// pass's wait timeout, so a pass that held the publish off fails here rather
/// than by its own timeout.
async fn publish_during<T: Send + 'static>(
    provider: &CayenneTableProvider,
    staged: CayenneCdcWrite,
    pass: impl Future<Output = T> + Send + 'static,
) -> T {
    let pass = tokio::spawn(pass);
    // The pass waits holding admission, so no new append stages, or, if it
    // waits under `write_lock`, holding that; nothing else in the test holds
    // either.
    let deadline = Instant::now() + PASS_START_TIMEOUT;
    while !(provider.append_admission_held_exclusively()
        || provider.write_lock_arc().try_lock().is_err())
    {
        assert!(
            !pass.is_finished() && Instant::now() < deadline,
            "premise: the pass waits for the staged append"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let started = Instant::now();
    staged.finish().await.expect("the staged append publishes");
    let waited = started.elapsed();
    assert!(
        waited < STAGED_WRITE_DRAIN_TIMEOUT / 2,
        "the staged append published after {waited:?}, behind a pass that waited for it"
    );
    pass.await.expect("the pass runs")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_rewrite_waits_for_a_staged_append_without_holding_its_publish_off() {
    let table = seeded_table("full_rewrite_staged_publish", false).await;
    let provider = &table.provider;
    let staged = stage_append(provider).await;
    let compactor = Arc::clone(provider);
    let compacted = publish_during(provider, staged, async move {
        let _pass = compactor.compaction_lock.write().await;
        compactor
            .rewrite_current_snapshot_for_compaction_tracked(None)
            .await
    })
    .await;
    assert!(
        matches!(compacted, Ok(true)),
        "the full rewrite commits once the append has published: {compacted:?}"
    );
    assert_eq!(
        scan_sorted_ids(provider).await,
        expected_ids(),
        "every row once"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_schema_evolution_waits_for_a_staged_append_without_holding_its_publish_off() {
    let table = seeded_table("schema_evolution_staged_publish", false).await;
    let provider = &table.provider;
    // Relaxing `value`'s nullability widens the schema without a new column.
    let evolved = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, true),
    ]));
    let plan = match classify(
        &schema(),
        &evolved,
        &EvolutionContext {
            constraint_columns: &provider.table_metadata.primary_key,
        },
    ) {
        SchemaEvolution::Widening(plan) => plan,
        other => panic!("relaxed nullability must classify as a widening, got {other:?}"),
    };
    let staged = stage_append(provider).await;
    let table_to_evolve = Arc::clone(provider);
    publish_during(provider, staged, async move {
        table_to_evolve.evolve_schema_live(&plan).await
    })
    .await
    .expect("the schema evolves once the append has published");
    assert!(
        provider
            .table_schema()
            .field_with_name("value")
            .expect("the table has `value`")
            .is_nullable(),
        "the evolved schema is live"
    );
    assert_eq!(
        scan_sorted_ids(provider).await,
        expected_ids(),
        "every row once"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_datalake_promotion_waits_for_a_staged_append_without_holding_its_publish_off() {
    let table = seeded_table("promotion_staged_publish", true).await;
    let provider = &table.provider;
    let staged = stage_append(provider).await;
    let table_to_promote = Arc::clone(provider);
    let outcome = publish_during(provider, staged, async move {
        table_to_promote.promote_warm_to_cold().await
    })
    .await;
    assert!(
        matches!(outcome, Ok(true)),
        "the promotion commits once the append has published: {outcome:?}"
    );
    assert_eq!(
        scan_sorted_ids(provider).await,
        expected_ids(),
        "every row once"
    );
}
