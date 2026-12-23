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

//! A grouped inline write releases `write_lock` before its group commits and
//! publishes. What it committed is published even when its caller is dropped
//! in that window, and the entry it hands the inline cache at its publish is
//! the one the readers would build.

use super::*;

use tokio::sync::Notify;

const STEP_TIMEOUT: Duration = Duration::from_secs(10);

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

/// A table whose appends go inline and take the grouped path: no stream
/// segments, and no checkpoint or background pass of its own. With `keyed`,
/// `id` is its primary key and an append upserts; otherwise it has none.
async fn grouped_inline_table(
    name: &str,
    keyed: bool,
) -> (CayenneTableProvider, tempfile::TempDir, SessionContext) {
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
            table_name: name.to_string(),
            schema: schema(),
            primary_key: if keyed {
                vec!["id".to_string()]
            } else {
                vec![]
            },
            on_conflict: keyed.then(|| {
                OnConflict::Upsert(
                    datafusion_table_providers::util::column_reference::ColumnReference::new(vec![
                        "id".to_string(),
                    ]),
                )
            }),
            base_path: dir.path().join("data").to_string_lossy().into_owned(),
            partition_column: None,
            vortex_config: VortexConfig {
                inline_max_rows: 1_000,
                inline_max_bytes: 16 * 1024 * 1024,
                inline_max_buffer_bytes: 16 * 1024 * 1024,
                inline_flush_max_rows: 1_000_000,
                inline_flush_max_segments: 1_000_000,
                inline_flush_max_bytes: 64 * 1024 * 1024,
                stream_publish_interval_ms: 0,
                compaction_background_interval_ms: 3_600_000,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("table created");
    (provider, dir, ctx)
}

/// Park the next inline write between its commit and its publish: `parked` is
/// notified once it is there, and it publishes once `resume` is notified.
fn park_next_inline_publish(provider: &CayenneTableProvider) -> (Arc<Notify>, Arc<Notify>) {
    let parked = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let (parked_in_hook, resume_in_hook) = (Arc::clone(&parked), Arc::clone(&resume));
    *provider.test_pre_inline_publish_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            parked_in_hook.notify_one();
            resume_in_hook.notified().await;
        })
    }));
    (parked, resume)
}

fn spawn_insert(provider: &CayenneTableProvider, ids: &[i64]) -> tokio::task::JoinHandle<()> {
    let provider = provider.clone_for_write();
    let batch = id_value_batch(schema(), ids, ids);
    tokio::spawn(async move { insert_batch(&provider, batch).await })
}

async fn eventually_scans(provider: &CayenneTableProvider, ids: &[i64], what: &str) {
    let deadline = Instant::now() + STEP_TIMEOUT;
    loop {
        let scanned = scan_sorted_ids(provider).await;
        if scanned == ids {
            return;
        }
        assert!(Instant::now() < deadline, "{what}: scanned {scanned:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A grouped write whose caller is dropped after its group committed and
/// before it published (a client that disconnects or times out) still
/// publishes its rows, and the table stays usable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grouped_write_dropped_before_its_publish_still_publishes_its_rows() {
    let (provider, _dir, _ctx) = grouped_inline_table("grouped_write_dropped", false).await;
    let ids: Vec<i64> = (0..10).collect();

    let (parked, resume) = park_next_inline_publish(&provider);
    let insert = spawn_insert(&provider, &ids);
    tokio::time::timeout(STEP_TIMEOUT, parked.notified())
        .await
        .expect("premise: the write committed and reached its publish");
    insert.abort();
    let _ = insert.await;
    resume.notify_one();

    eventually_scans(
        &provider,
        &ids,
        "the committed rows of the dropped write are published",
    )
    .await;
    provider
        .ensure_publication_outcome_known()
        .expect("the table still knows what it published");
}

/// A pure append to a table with a primary key hands the readers its own entry
/// at its publish, so the scan after it decodes nothing; an append whose
/// publish follows a later sequence leaves its entry to the readers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyed_append_hands_its_entry_to_the_inline_cache() {
    let (provider, _dir, _ctx) = grouped_inline_table("keyed_own_append", true).await;
    assert!(
        !provider.is_position_based(),
        "premise: the table deletes by key"
    );
    insert_batch(&provider, id_value_batch(schema(), &[1], &[1])).await;
    insert_batch(&provider, id_value_batch(schema(), &[2], &[2])).await;
    assert_eq!(scan_sorted_ids(&provider).await, vec![1, 2]);
    let filled = provider.inline_cache_refills();

    insert_batch(&provider, id_value_batch(schema(), &[3], &[3])).await;
    assert_eq!(scan_sorted_ids(&provider).await, vec![1, 2, 3]);
    let after_own_append = provider.inline_cache_refills() - filled;

    // A sequence handed out between the append's commit and its publish.
    let (parked, resume) = park_next_inline_publish(&provider);
    let insert = spawn_insert(&provider, &[4]);
    tokio::time::timeout(STEP_TIMEOUT, parked.notified())
        .await
        .expect("premise: the write committed and reached its publish");
    provider
        .reserve_sequences_local(1)
        .await
        .expect("sequence reserved");
    resume.notify_one();
    insert.await.expect("insert finished");
    assert_eq!(scan_sorted_ids(&provider).await, vec![1, 2, 3, 4]);
    let after_later_sequence = provider.inline_cache_refills() - filled;

    assert_eq!(
        (after_own_append, after_later_sequence),
        (0, 1),
        "refills of the inline cache: after a pure append, and after one whose publish \
         followed a later sequence"
    );
}

/// A key delete with a sequence above a parked append's, published before the
/// append publishes, hides the appended row of its key: the append's publish
/// must not hand the readers an entry that still holds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_delete_published_above_a_parked_append_hides_its_row() {
    let (provider, _dir, _ctx) = grouped_inline_table("keyed_delete_above_append", true).await;
    insert_batch(&provider, id_value_batch(schema(), &[1], &[1])).await;
    insert_batch(&provider, id_value_batch(schema(), &[2], &[2])).await;
    assert_eq!(scan_sorted_ids(&provider).await, vec![1, 2]);

    let (parked, resume) = park_next_inline_publish(&provider);
    let insert = spawn_insert(&provider, &[3, 4]);
    tokio::time::timeout(STEP_TIMEOUT, parked.notified())
        .await
        .expect("premise: the write committed and reached its publish");
    // A delete of key 3 that took its sequence after the append's and
    // published first, as a delete's publish puts its keys in the index.
    let delete_sequence = provider
        .reserve_sequences_local(1)
        .await
        .expect("sequence reserved");
    provider.update_file_deletion_cache(&[3], &[], delete_sequence);
    resume.notify_one();
    insert.await.expect("insert finished");

    assert_eq!(
        scan_sorted_ids(&provider).await,
        vec![1, 2, 4],
        "the delete published above the append hides its row of key 3"
    );
}
