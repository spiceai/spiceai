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

//! A merge or a bake of protected snapshots changes which files a query reads,
//! and the files it merged are deleted once their retention ends. A query that
//! follows it with no write in between must read the merged file.

use super::*;
use crate::metadata::DeletionMode;

const WRITES: i64 = 3;

#[derive(Clone, Copy, Debug)]
enum Pass {
    Merge,
    Bake,
}

/// A table with one protected snapshot per write, read once, then compacted by
/// `pass`: what a query answers once the merged files are deleted.
async fn rows_after(pass: Pass, name: &str) {
    let ctx = SessionContext::new();
    let (provider, catalog, _store) = create_object_native_upsert_table(
        name,
        &ctx,
        VortexConfig {
            inline_max_rows: 0,
            deletion_mode: DeletionMode::Key,
            compaction_trigger_protected_snapshots: 2,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
    )
    .await;
    let quiet = provider.compaction_lock.write().await;
    for id in 0..WRITES {
        insert_batch(
            &provider,
            id_value_batch(provider.table_schema(), &[id], &[id * 10]),
        )
        .await;
    }
    release_compaction_quiet(&provider, quiet).await;
    let merged_away = provider.protected_snapshot_ids();
    assert!(
        merged_away.len() >= 2,
        "precondition: the pass has runs to merge, got {merged_away:?}"
    );
    let expected: Vec<(i64, i64)> = (0..WRITES).map(|id| (id, id * 10)).collect();
    assert_eq!(
        collect_id_value_pairs(&ctx, &provider, name).await,
        expected
    );

    let committed = match pass {
        Pass::Merge => {
            provider
                .compact_protected_snapshots_subset(usize::MAX)
                .await
        }
        Pass::Bake => provider.bake_seq_prefix_protected_snapshots().await,
    }
    .expect("the pass");
    assert!(committed, "precondition: the pass committed");

    let retired = catalog
        .retired_files(&provider.table_metadata.table_id)
        .await
        .expect("the retired files")
        .expect("a settled record");
    assert!(!retired.is_empty(), "precondition: the pass retired files");
    // `reclaim_retired_snapshots_now` without dropping the cached scan view.
    for _ in 0..5 {
        provider.adopt_durable_retirements().await;
        provider.elapse_data_file_retention();
        provider.sweep_retired_snapshot_dirs_now().await;
        if !provider.retention_restarted(&retired).await {
            break;
        }
    }
    assert_eq!(
        catalog
            .retired_files(&provider.table_metadata.table_id)
            .await
            .expect("the retired files"),
        Some(Vec::new()),
        "precondition: the merged files are deleted"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, &provider, name).await,
        expected,
        "a query after the {pass:?} reads the merged file"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_after_a_merge_does_not_read_the_files_it_merged() {
    rows_after(Pass::Merge, "view_after_merge").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_after_a_bake_does_not_read_the_files_it_merged() {
    rows_after(Pass::Bake, "view_after_bake").await;
}
