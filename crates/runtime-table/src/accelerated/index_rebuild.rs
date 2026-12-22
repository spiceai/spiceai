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

//! Rebuilds, at startup, an index that holds none of the rows its accelerator already holds,
//! and replaces a replica's sidecar search index from the committed acceleration.
//!
//! An index whose entries live outside the accelerated table — an in-memory full-text index,
//! or a file-backed one whose directory a snapshot bootstrap did not restore — is filled only
//! by the acceleration write path. An accelerator that keeps its rows across a restart is
//! refreshed with only what it is missing (or, for a checkpointed full-refresh dataset with no
//! `refresh_check_interval`, not at all), so nothing would ever write the rows it already holds
//! into that index, and every search would answer from an empty or partial index (#14618).
//!
//! A replica never runs that write path. Sidecar indexes that
//! [`Index::follows_committed_accelerator`] are filled by
//! [`replace_indexes_from_accelerator`] from the committed table, and again whenever the
//! writer's catalog revision moves.

use std::sync::Arc;

use datafusion::catalog::TableProvider;
use datafusion::common::TableReference;
use datafusion::error::DataFusionError;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::physical_plan::execute_stream;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use spice_table::{Index, WriteWindow};

use super::sink::{finalize_indexes, prepare_indexes, rollback_indexes};

const SINK_NAME: &str = "IndexRebuild";
const REPLICA_SINK_NAME: &str = "ReplicaIndexFollow";

/// Replays every row `accelerator` holds through each of `indexes` that reports
/// [`Index::requires_rebuild`], returning how many rows were replayed (`None` when no index
/// needed it).
///
/// The replay runs in a [`WriteWindow::Rebuild`] window rather than a replacing one: an index
/// that needs a rebuild holds nothing to clear, and an index composed with a durable store
/// (a compound over Elasticsearch) must not have that store wiped to rebuild its other half.
/// The window also tells a stream-attached index it may defer its commit, so a replay that
/// fails part-way leaves nothing committed and the next startup replays it again.
///
/// # Errors
///
/// Returns the first error from scanning the accelerator, preparing, computing or finalizing an
/// index. The indexes that opened a window are rolled back first, so a partial replay is never
/// published.
///
/// The scan runs in `runtime_env`, which must carry the object-store registrations the
/// accelerator reads through: a default `RuntimeEnv` has none, and an object-store-backed
/// acceleration would fail to scan.
pub(crate) async fn rebuild_indexes_from_accelerator(
    dataset_name: &TableReference,
    accelerator: &Arc<dyn TableProvider>,
    indexes: &[Arc<dyn Index + Send + Sync>],
    runtime_env: Arc<RuntimeEnv>,
) -> Result<Option<usize>, DataFusionError> {
    replay_matching(
        dataset_name,
        accelerator,
        indexes,
        runtime_env,
        SINK_NAME,
        WriteWindow::Rebuild,
        Index::requires_rebuild,
        "Rebuilding",
    )
    .await
}

/// Replays every row `accelerator` holds through each of `indexes` that reports
/// [`Index::follows_committed_accelerator`], in a [`WriteWindow::ReplaceAll`] window so a
/// later writer refresh replaces the replica's index rather than merging into it.
///
/// The caller has already told stream-attached indexes they have no stream
/// ([`Index::replica_has_no_stream`]), so the replacing window may defer and clear.
///
/// # Errors
///
/// Returns the first error from scanning the accelerator, preparing, computing or finalizing an
/// index. The indexes that opened a window are rolled back first, so a partial replay is never
/// published.
pub(crate) async fn replace_indexes_from_accelerator(
    dataset_name: &TableReference,
    accelerator: &Arc<dyn TableProvider>,
    indexes: &[Arc<dyn Index + Send + Sync>],
    runtime_env: Arc<RuntimeEnv>,
) -> Result<Option<usize>, DataFusionError> {
    replay_matching(
        dataset_name,
        accelerator,
        indexes,
        runtime_env,
        REPLICA_SINK_NAME,
        WriteWindow::ReplaceAll,
        Index::follows_committed_accelerator,
        "Replacing",
    )
    .await
}

#[expect(clippy::too_many_arguments)]
async fn replay_matching(
    dataset_name: &TableReference,
    accelerator: &Arc<dyn TableProvider>,
    indexes: &[Arc<dyn Index + Send + Sync>],
    runtime_env: Arc<RuntimeEnv>,
    sink_name: &'static str,
    window: WriteWindow,
    keep: impl Fn(&(dyn Index + Send + Sync)) -> bool,
    action: &'static str,
) -> Result<Option<usize>, DataFusionError> {
    let indexes: Vec<Arc<dyn Index + Send + Sync>> = indexes
        .iter()
        .filter(|index| keep(index.as_ref()))
        .map(Arc::clone)
        .collect();
    if indexes.is_empty() {
        return Ok(None);
    }

    tracing::debug!(
        "{action} {} index(es) of dataset {dataset_name} from its acceleration",
        indexes.len()
    );

    prepare_indexes(sink_name, indexes.iter(), window).await?;

    match replay(accelerator, &indexes, runtime_env).await {
        Ok(rows) => {
            finalize_indexes(sink_name, indexes.iter()).await?;
            Ok(Some(rows))
        }
        Err(e) => {
            rollback_indexes(sink_name, indexes.iter()).await;
            Err(e)
        }
    }
}

async fn replay(
    accelerator: &Arc<dyn TableProvider>,
    indexes: &[Arc<dyn Index + Send + Sync>],
    runtime_env: Arc<RuntimeEnv>,
) -> Result<usize, DataFusionError> {
    let ctx =
        SessionContext::new_with_config_rt(util::session_state::session_config(), runtime_env);
    let state = ctx.state();
    let plan = accelerator.scan(&state, None, &[], None).await?;
    let mut stream = execute_stream(plan, ctx.task_ctx())?;

    let mut rows = 0;
    while let Some(batch) = stream.try_next().await? {
        if batch.num_rows() == 0 {
            continue;
        }
        rows += batch.num_rows();
        for index in indexes {
            index.compute_index(vec![batch.clone()]).await?;
        }
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use arrow::array::{Int32Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema};
    use async_trait::async_trait;
    use datafusion::datasource::MemTable;
    use parking_lot::Mutex;

    use super::*;

    /// Records what the rebuild drives through it.
    #[derive(Debug, Default)]
    struct RecordingIndex {
        requires_rebuild: bool,
        follows_committed: bool,
        fail_compute: bool,
        started: Mutex<Vec<WriteWindow>>,
        rows: AtomicUsize,
        completed: AtomicBool,
        failed: AtomicBool,
    }

    impl RecordingIndex {
        fn new(requires_rebuild: bool) -> Arc<Self> {
            Arc::new(Self {
                requires_rebuild,
                ..Self::default()
            })
        }

        fn following() -> Arc<Self> {
            Arc::new(Self {
                follows_committed: true,
                ..Self::default()
            })
        }
    }

    #[async_trait]
    impl Index for RecordingIndex {
        async fn prepare_publish(
            &self,
        ) -> datafusion::error::Result<Option<Box<dyn spice_table::PreparedPublication>>> {
            Ok(None)
        }

        fn publication(&self, _window: spice_table::WriteWindow) -> spice_table::IndexPublication {
            spice_table::IndexPublication::AsItWrites
        }
        fn name(&self) -> &'static str {
            "recording"
        }

        fn required_columns(&self) -> Vec<String> {
            vec!["id".to_string()]
        }

        async fn compute_index(
            &self,
            batches: Vec<RecordBatch>,
        ) -> Result<Vec<RecordBatch>, DataFusionError> {
            if self.fail_compute {
                return Err(DataFusionError::Execution("index write failed".to_string()));
            }
            self.rows.fetch_add(
                batches.iter().map(RecordBatch::num_rows).sum(),
                Ordering::SeqCst,
            );
            Ok(batches)
        }

        async fn on_write_start(&self, window: WriteWindow) -> Result<(), DataFusionError> {
            self.started.lock().push(window);
            Ok(())
        }

        async fn on_write_complete(&self) -> Result<(), DataFusionError> {
            self.completed.store(true, Ordering::SeqCst);
            Ok(())
        }

        async fn on_write_failed(&self) -> Result<(), DataFusionError> {
            self.failed.store(true, Ordering::SeqCst);
            Ok(())
        }

        fn requires_rebuild(&self) -> bool {
            self.requires_rebuild
        }

        fn follows_committed_accelerator(&self) -> bool {
            self.follows_committed
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    /// An accelerator already holding `ids`, split over two batches so the replay has to
    /// stream rather than see a single batch.
    fn accelerator(ids: &[i32]) -> Arc<dyn TableProvider> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let (first, second) = ids.split_at(ids.len() / 2);
        let batches = [first, second]
            .into_iter()
            .map(|ids| {
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int32Array::from(ids.to_vec()))],
                )
                .expect("valid batch")
            })
            .collect();
        Arc::new(MemTable::try_new(schema, vec![batches]).expect("valid table"))
    }

    fn erase(indexes: &[&Arc<RecordingIndex>]) -> Vec<Arc<dyn Index + Send + Sync>> {
        indexes
            .iter()
            .map(|index| Arc::clone(*index) as Arc<dyn Index + Send + Sync>)
            .collect()
    }

    /// Regression test for #14618: an index that starts empty over an accelerator that kept
    /// its rows is given every one of them, in one rebuild window that is then committed.
    #[tokio::test]
    async fn an_empty_index_is_given_every_row_the_accelerator_holds() {
        let empty = RecordingIndex::new(true);
        let rows = rebuild_indexes_from_accelerator(
            &TableReference::bare("docs"),
            &accelerator(&[1, 2, 3, 4, 5]),
            &erase(&[&empty]),
            Arc::new(RuntimeEnv::default()),
        )
        .await
        .expect("rebuild succeeds");

        assert_eq!(rows, Some(5));
        assert_eq!(empty.rows.load(Ordering::SeqCst), 5);
        assert_eq!(*empty.started.lock(), vec![WriteWindow::Rebuild]);
        assert!(empty.completed.load(Ordering::SeqCst));
        assert!(!empty.failed.load(Ordering::SeqCst));
    }

    /// An index whose entries already exist (co-located vectors, a surviving file index) is
    /// neither opened nor written: replaying through it would recompute what it holds.
    #[tokio::test]
    async fn an_index_that_holds_its_rows_is_left_alone() {
        let populated = RecordingIndex::new(false);
        let empty = RecordingIndex::new(true);
        rebuild_indexes_from_accelerator(
            &TableReference::bare("docs"),
            &accelerator(&[1, 2]),
            &erase(&[&populated, &empty]),
            Arc::new(RuntimeEnv::default()),
        )
        .await
        .expect("rebuild succeeds");

        assert_eq!(populated.rows.load(Ordering::SeqCst), 0);
        assert!(populated.started.lock().is_empty());
        assert!(!populated.completed.load(Ordering::SeqCst));
        assert_eq!(empty.rows.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn nothing_runs_when_no_index_needs_a_rebuild() {
        let populated = RecordingIndex::new(false);
        let rows = rebuild_indexes_from_accelerator(
            &TableReference::bare("docs"),
            &accelerator(&[1, 2]),
            &erase(&[&populated]),
            Arc::new(RuntimeEnv::default()),
        )
        .await
        .expect("rebuild succeeds");

        assert_eq!(rows, None);
        assert!(populated.started.lock().is_empty());
    }

    /// An empty accelerator still opens and commits the window, so the index ends in a known
    /// (empty) state rather than a dangling one.
    #[tokio::test]
    async fn an_empty_accelerator_commits_an_empty_window() {
        let empty = RecordingIndex::new(true);
        let rows = rebuild_indexes_from_accelerator(
            &TableReference::bare("docs"),
            &accelerator(&[]),
            &erase(&[&empty]),
            Arc::new(RuntimeEnv::default()),
        )
        .await
        .expect("rebuild succeeds");

        assert_eq!(rows, Some(0));
        assert!(empty.completed.load(Ordering::SeqCst));
    }

    /// A failed replay is rolled back and reported, never committed as a partial index.
    #[tokio::test]
    async fn a_failed_replay_is_rolled_back_and_reported() {
        let failing = Arc::new(RecordingIndex {
            requires_rebuild: true,
            fail_compute: true,
            ..RecordingIndex::default()
        });
        let err = rebuild_indexes_from_accelerator(
            &TableReference::bare("docs"),
            &accelerator(&[1, 2]),
            &erase(&[&failing]),
            Arc::new(RuntimeEnv::default()),
        )
        .await
        .expect_err("a failed index write fails the rebuild");

        assert!(err.to_string().contains("index write failed"), "{err}");
        assert!(failing.failed.load(Ordering::SeqCst));
        assert!(!failing.completed.load(Ordering::SeqCst));
    }

    /// The replay scans the accelerator through the `RuntimeEnv` it is given. An acceleration
    /// read through an object store is registered only in the runtime's own environment, and a
    /// default environment cannot read it at all.
    #[tokio::test]
    async fn the_rebuild_scans_through_the_runtime_env_it_is_given() {
        use datafusion::datasource::file_format::csv::CsvFormat;
        use datafusion::datasource::listing::{
            ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
        };
        use datafusion::execution::object_store::ObjectStoreUrl;
        use object_store::{ObjectStoreExt, PutPayload, memory::InMemory, path::Path};

        let store = Arc::new(InMemory::new());
        store
            .put(
                &Path::from("docs/part.csv"),
                PutPayload::from_static(b"id\n1\n2\n3\n"),
            )
            .await
            .expect("the object is written");
        let runtime_env = Arc::new(RuntimeEnv::default());
        runtime_env.register_object_store(
            ObjectStoreUrl::parse("mem://bucket")
                .expect("valid object store URL")
                .as_ref(),
            store,
        );

        let config = ListingTableConfig::new(
            ListingTableUrl::parse("mem://bucket/docs/").expect("valid table URL"),
        )
        .with_listing_options(
            ListingOptions::new(Arc::new(CsvFormat::default())).with_file_extension(".csv"),
        )
        .with_schema(Arc::new(Schema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )])));
        let accelerator: Arc<dyn TableProvider> =
            Arc::new(ListingTable::try_new(config).expect("valid listing table"));

        let unreadable = RecordingIndex::new(true);
        let err = rebuild_indexes_from_accelerator(
            &TableReference::bare("docs"),
            &accelerator,
            &erase(&[&unreadable]),
            Arc::new(RuntimeEnv::default()),
        )
        .await
        .expect_err("a default environment has no store registered for the acceleration");
        assert!(
            err.to_string().contains("No suitable object store found"),
            "{err}"
        );
        assert!(unreadable.failed.load(Ordering::SeqCst));

        let rebuilt = RecordingIndex::new(true);
        let rows = rebuild_indexes_from_accelerator(
            &TableReference::bare("docs"),
            &accelerator,
            &erase(&[&rebuilt]),
            runtime_env,
        )
        .await
        .expect("the rebuild reads the acceleration through the runtime's environment");
        assert_eq!(rows, Some(3));
        assert_eq!(rebuilt.rows.load(Ordering::SeqCst), 3);
        assert!(rebuilt.completed.load(Ordering::SeqCst));
    }

    /// The error a failed rebuild surfaces names the dataset, says it is not loaded, and links
    /// the docs, so a reword cannot quietly drop the resource, the consequence, or the fix.
    #[test]
    fn a_failed_rebuild_names_the_dataset_and_that_it_is_not_loaded() {
        let err = super::super::Error::FailedToRebuildIndex {
            dataset_name: "docs".to_string(),
            source: DataFusionError::Execution("index write failed".to_string()),
        };

        assert_eq!(
            err.to_string(),
            "Failed to rebuild the search index of dataset 'docs' from its acceleration, so the \
             dataset is not loaded rather than answering searches from an incomplete index. Fix \
             the cause below and restart; for details, visit: \
             https://spiceai.org/docs/features/search/full-text-search. Cause: Execution error: \
             index write failed"
        );
    }

    /// A replica replays indexes that follow the committed table, even when they already
    /// hold documents (`requires_rebuild` is false after the first fill), in a replacing
    /// window so a later writer refresh is not merged into a stale index.
    #[tokio::test]
    async fn a_replica_replaces_indexes_that_follow_the_committed_table() {
        let following = RecordingIndex::following();
        let startup_only = RecordingIndex::new(true);
        let rows = replace_indexes_from_accelerator(
            &TableReference::bare("docs"),
            &accelerator(&[1, 2, 3]),
            &erase(&[&following, &startup_only]),
            Arc::new(RuntimeEnv::default()),
        )
        .await
        .expect("replace succeeds");

        assert_eq!(rows, Some(3));
        assert_eq!(following.rows.load(Ordering::SeqCst), 3);
        assert_eq!(*following.started.lock(), vec![WriteWindow::ReplaceAll]);
        assert!(following.completed.load(Ordering::SeqCst));
        assert_eq!(startup_only.rows.load(Ordering::SeqCst), 0);
        assert!(startup_only.started.lock().is_empty());
    }

    /// An index that does not follow the committed table is left alone by the replica
    /// replace path, including one that would still ask for a startup rebuild.
    #[tokio::test]
    async fn a_replica_replace_skips_indexes_that_do_not_follow() {
        let startup_only = RecordingIndex::new(true);
        let rows = replace_indexes_from_accelerator(
            &TableReference::bare("docs"),
            &accelerator(&[1, 2]),
            &erase(&[&startup_only]),
            Arc::new(RuntimeEnv::default()),
        )
        .await
        .expect("replace succeeds");

        assert_eq!(rows, None);
        assert!(startup_only.started.lock().is_empty());
    }

    /// The error a failed replica follow surfaces names the dataset, says search still
    /// misses rows, and links the docs, so a reword cannot quietly drop the resource, the
    /// consequence, or the fix.
    #[test]
    fn a_failed_replica_follow_names_the_dataset_and_that_search_misses_rows() {
        let err = super::super::Error::FailedToFollowReplicaIndex {
            dataset_name: "docs".to_string(),
            source: DataFusionError::Execution("index write failed".to_string()),
        };

        assert_eq!(
            err.to_string(),
            "Failed to rebuild the search index of dataset 'docs' from the committed \
             acceleration, so `text_search` and `/v1/search` on this replica still miss rows the \
             table holds. Retrying. For details, visit: \
             https://spiceai.org/docs/features/search/full-text-search. Cause: Execution error: \
             index write failed"
        );
    }
}
