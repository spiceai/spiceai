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
//! in that window.

use super::*;

use tokio::sync::Notify;

const STEP_TIMEOUT: Duration = Duration::from_secs(10);

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

/// A table with no primary key whose appends go inline and take the grouped
/// path: no stream segments, and no checkpoint or background pass of its own.
async fn grouped_inline_table(
    name: &str,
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
            primary_key: vec![],
            on_conflict: None,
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
    let (provider, _dir, _ctx) = grouped_inline_table("grouped_write_dropped").await;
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
