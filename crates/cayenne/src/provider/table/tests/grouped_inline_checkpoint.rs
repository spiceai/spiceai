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

//! Under group commit, a write that has finished nearly always has a publish
//! waiting for its group's commit. An inline checkpoint that comes due must
//! not end on such a sealed publish before it takes `write_lock`: under
//! constant grouped writes every pass would see one, and the inline corpus
//! would never flush.

use super::*;

const FLUSH_MAX_ROWS: i64 = 100;
/// A same-record scope no write of the test runs in.
const SEALED_SCOPE: u64 = u64::MAX;
/// How long the test waits for the checkpoint pass to reach each step.
const PASS_TIMEOUT: Duration = Duration::from_secs(10);

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

async fn inlined_rows(provider: &CayenneTableProvider) -> i64 {
    provider
        .catalog
        .get_inlined_data_count(&provider.table_metadata.table_id)
        .await
        .expect("count the inline rows")
}

fn checkpoint_idle(provider: &CayenneTableProvider) -> bool {
    provider.inline_checkpoint_state.load(Ordering::Acquire) == super::super::COALESCED_TASK_IDLE
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_due_inline_checkpoint_flushes_once_a_sealed_group_publish_publishes() {
    let dir = tempfile::tempdir().expect("temp dir created");
    let catalog = Arc::new(
        CayenneCatalog::new(format!(
            "sqlite://{}/cayenne.db",
            dir.path().to_str().expect("temp path should be UTF-8")
        ))
        .expect("catalog created"),
    ) as Arc<dyn MetadataCatalog>;
    catalog.init().await.expect("catalog initialized");
    let ctx = SessionContext::new();
    let provider = CayenneTableProviderBuilder::new(catalog, ctx.runtime_env())
        .create(CreateTableOptions {
            table_name: "grouped_inline_checkpoint".to_string(),
            schema: schema(),
            primary_key: vec![],
            on_conflict: None,
            base_path: dir.path().join("data").to_string_lossy().into_owned(),
            partition_column: None,
            vortex_config: VortexConfig {
                inline_max_rows: 1_000,
                inline_max_bytes: 16 * 1024 * 1024,
                inline_max_buffer_bytes: 16 * 1024 * 1024,
                inline_flush_max_rows: FLUSH_MAX_ROWS,
                inline_flush_max_segments: 1_000_000,
                inline_flush_max_bytes: 64 * 1024 * 1024,
                compaction_background_interval_ms: 3_600_000,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("table created");

    // Another scope's write that has finished: its change waits only for its
    // group's commit.
    let sealed = provider.hold_unpublished(SEALED_SCOPE, super::super::UnpublishedKind::Publish);
    provider.seal_unpublished(SEALED_SCOPE);

    let ids: Vec<i64> = (0..2 * FLUSH_MAX_ROWS).collect();
    insert_batch(&provider, id_value_batch(schema(), &ids, &ids)).await;
    assert_eq!(
        inlined_rows(&provider).await,
        2 * FLUSH_MAX_ROWS,
        "premise: the append went inline, over the flush cap"
    );

    // The pass the append scheduled either waits for the sealed publish under
    // `write_lock` or has ended.
    let deadline = Instant::now() + PASS_TIMEOUT;
    while !checkpoint_idle(&provider) && provider.write_lock_arc().try_lock().is_ok() {
        assert!(
            Instant::now() < deadline,
            "the checkpoint pass neither waited nor ended"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    sealed.release();
    let deadline = Instant::now() + PASS_TIMEOUT;
    while !checkpoint_idle(&provider) {
        assert!(Instant::now() < deadline, "the checkpoint pass did not end");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    assert_eq!(
        inlined_rows(&provider).await,
        0,
        "the due checkpoint flushed the inline corpus once the sealed publish published"
    );
    assert_eq!(scan_sorted_ids(&provider).await, ids, "every row once");
}

/// The changes unpublished in a table, each by scope and whether that scope has
/// sealed.
fn unpublished(changes: &[(u64, UnpublishedKind, bool)]) -> UnpublishedScopes {
    let mut scopes = UnpublishedScopes::default();
    for (scope, kind, sealed) in changes {
        scopes.add(*scope, kind);
        if *sealed {
            scopes.sealed.insert(*scope);
        }
    }
    scopes
}

#[test]
fn a_flush_does_not_wait_for_an_append_into_the_current_snapshot() {
    let sealed = unpublished(&[(1, UnpublishedKind::Appended, true)]);
    assert!(sealed.blocks_reload(), "a reload waits for it");
    assert!(!sealed.flush_should_wait());
}

#[test]
fn an_unsealed_append_does_not_end_a_flushs_wait_for_a_sealed_publish() {
    let mut scopes = unpublished(&[
        (1, UnpublishedKind::Publish, true),
        (2, UnpublishedKind::Appended, false),
    ]);
    assert!(scopes.flush_should_wait());
    scopes.remove(1, &UnpublishedKind::Publish);
    assert!(
        !scopes.flush_should_wait(),
        "once the sealed scope published"
    );
}

#[test]
fn a_flush_does_not_wait_for_a_scope_that_may_still_write() {
    let scopes = unpublished(&[
        (1, UnpublishedKind::Publish, true),
        (2, UnpublishedKind::Publish, false),
    ]);
    assert!(!scopes.flush_should_wait());
}
