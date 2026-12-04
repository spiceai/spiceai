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

//! Reading the partition logs of a dataset as replicas, at one snapshot.
//!
//! A write across partitions commits through a transaction across logs: a
//! `Prepare` in each partition's log, a decision, then a `Resolve` in each.
//! A replica follows each partition's log on its own, so it can hold one
//! partition's `Resolve` while another's log holds only the `Prepare`, or
//! nothing yet. Two rules keep the transaction whole in what it serves:
//!
//! - **Resolution.** A `Prepare` its log has not resolved is served from the
//!   transaction's decision: read the decision, then the intent. A committed
//!   decision read while the intent exists is the transaction's outcome, and
//!   the prepared actions are served before the log's `Resolve` is followed;
//!   an aborted or absent one hides them. With the intent gone, every
//!   participant has resolved, so the log is followed again for its `Resolve`.
//! - **Closure.** Follows of one dataset's partitions take turns, and each one
//!   that may change which transactions show (a committing `Resolve` followed,
//!   a `Prepare` served from its decision, the log read again) raises the
//!   dataset's snapshot number. A scan of the partitioned table reads the
//!   number before and after it plans its partitions, and plans them all again
//!   when it moved. A replica's scan follows each partition's log before it
//!   reads it, so a plan between two equal numbers read every partition after
//!   the last change: a transaction shown in one partition had its decision
//!   recorded before that change, and so before every other partition's
//!   follow, which found its `Prepare` or its `Resolve` and shows it too.

use super::{Domain, registry::ObjectNativeCatalog, transactions};
use crate::catalog::{CatalogError, CatalogResult, MetadataCatalog};
use std::sync::Arc;

/// How many times one partition's log is followed again for the `Resolve` of
/// a transaction whose records were removed.
const MAX_REREADS: usize = 4;
/// How long a scan or a follow waits for another follow of the same dataset's
/// partitions.
const WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// A dataset's partition logs as this instance serves them.
#[derive(Default)]
pub(super) struct PartitionView {
    /// Rises at each step that may change which transactions show; held for
    /// the length of each step.
    snapshot: tokio::sync::Mutex<u64>,
    /// For a dataset with one shared log, on a replica: held by an attempt to
    /// plan a scan of its partitions from its follow of the log to its end,
    /// with when the last such follow started.
    planning: Arc<tokio::sync::Mutex<Option<std::time::Instant>>>,
}

/// The dataset folder of a partition log's folder `<dataset>/partitions/<id>`.
pub(super) fn dataset_folder_of(folder: &str) -> Option<&str> {
    folder
        .split_once("/partitions/")
        .map(|(dataset, _)| dataset)
}

fn snapshot_wait_error(dataset: &str) -> CatalogError {
    CatalogError::InvalidOperationNoSource {
        message: format!(
            "Failed to read the partitions of dataset '{dataset}' at one snapshot: another read of its partitions did not finish within {}s, so the query was not answered. Retry the query; if it keeps failing, check that the dataset's location answers requests.",
            WAIT.as_secs()
        ),
    }
}

fn snapshot_unsettled_error(dataset: &str, cause: &str) -> CatalogError {
    CatalogError::InvalidOperationNoSource {
        message: format!(
            "Failed to read the partitions of dataset '{dataset}' at one snapshot ({cause}), so the query was not answered rather than show a write across its partitions in only some of them. Retry the query."
        ),
    }
}

impl ObjectNativeCatalog {
    /// Follow `domain`, a dataset's one shared log, for table `table_id`; then
    /// open the partitions other executors registered since, so this instance
    /// serves their rows.
    pub(super) async fn follow_shared(
        &self,
        domain: &Arc<Domain>,
        table_id: &str,
        served_revision: u64,
    ) -> CatalogResult<crate::catalog::FollowedCommits> {
        let before = domain.inner.take().await.revision;
        let followed = domain.follow_commits(table_id, served_revision).await?;
        if followed.revision != before && self.is_dataset_log(domain) {
            let _ddl = self.ddl.lock().await;
            self.refresh_routes(domain).await;
            self.open_partitions_of(domain).await?;
        }
        Ok(followed)
    }

    /// Follow `domain`, a dataset's one shared log, on a replica. The read of
    /// the log runs as a task of its own, so abandoning this never cuts it
    /// short.
    async fn follow_detached(&self, domain: &Arc<Domain>, table_id: &str) -> CatalogResult<()> {
        let followed = {
            let domain = Arc::clone(domain);
            let table_id = table_id.to_string();
            tokio::spawn(async move {
                let before = domain.inner.take().await.revision;
                MetadataCatalog::follow_commits(&*domain, &table_id, before)
                    .await
                    .map(|followed| (before, followed))
            })
        };
        let (before, followed) = followed
            .await
            .map_err(|source| CatalogError::TaskJoin { source })??;
        if followed.revision != before && self.is_dataset_log(domain) {
            let _ddl = self.ddl.lock().await;
            self.refresh_routes(domain).await;
            self.open_partitions_of(domain).await?;
        }
        Ok(())
    }

    fn partition_view(&self, dataset_folder: &str) -> Arc<PartitionView> {
        Arc::clone(
            self.partition_views
                .lock()
                .entry(dataset_folder.to_string())
                .or_default(),
        )
    }

    /// The snapshot number of the partitions of the dataset that holds table
    /// `table_id`, once no step of theirs is running: equal before and after a
    /// scan plans them exactly when no step that could change which
    /// transactions show ran in between. `None` for the name registry's tables.
    ///
    /// A partition log's state is also replaced whole outside these steps:
    /// when this instance takes it over, or stops writing it (its lease found
    /// another holder, it handed it back, or a commit found it taken over).
    /// Each replacement counts before it is visible, and the number includes
    /// the counts, so a scan that read a partition after a replacement also
    /// reads a moved number.
    ///
    /// The partitions of a dataset with one shared log are that log's tables.
    /// Inside an attempt to plan a scan ([`crate::catalog::plan_partitions_at_one_state`])
    /// a replica takes the dataset's planning turn here and keeps it until the
    /// attempt ends, then follows the log, within
    /// [`crate::metastore_layout::HEAD_CONFIRM_DEADLINE`], unless a follow that
    /// started after this call did already. The number also counts every
    /// changed state a replica publishes from the log, as a follow outside a
    /// scan does, and every replacement of the log's state.
    pub(super) async fn partition_snapshot(&self, table_id: &str) -> CatalogResult<Option<u64>> {
        let domain = self.for_table(table_id);
        let folder = dataset_folder_of(&domain.folder).unwrap_or(&domain.folder);
        if folder.is_empty() {
            return Ok(None);
        }
        // The dataset's partitions are tables of this one log, rather than
        // each the table of a partition log of its own.
        let shared_log = dataset_folder_of(&domain.folder).is_none()
            && !domain
                .read()
                .await?
                .state
                .tables
                .get(table_id)
                .is_some_and(|table| {
                    table.log_shape == cayenne_metastore_actions::proto::LogShape::Partition as i32
                });
        if shared_log
            && domain
                .inner
                .replica
                .load(std::sync::atomic::Ordering::Acquire)
            && let Some(scan) = crate::catalog::partition_scan()
            && !crate::catalog::scan_followed(&domain.folder)
        {
            let arrived = std::time::Instant::now();
            let planning = Arc::clone(&self.partition_view(folder).planning);
            let mut turn = tokio::time::timeout(WAIT, planning.lock_owned())
                .await
                .map_err(|_| snapshot_wait_error(domain.dataset_name()))?;
            if turn.is_none_or(|started| started < arrived) {
                let started = std::time::Instant::now();
                tokio::time::timeout(
                    crate::metastore_layout::HEAD_CONFIRM_DEADLINE,
                    self.follow_detached(&domain, table_id),
                )
                .await
                .map_err(|_| CatalogError::LocationUnreachable {
                    message: format!(
                        "no answer within {}",
                        crate::metastore_layout::describe_duration(
                            crate::metastore_layout::HEAD_CONFIRM_DEADLINE
                        )
                    ),
                })??;
                *turn = Some(started);
            }
            crate::catalog::note_followed(&scan, domain.folder.clone(), Box::new(turn));
        }
        let view = self.partition_view(folder);
        let snapshot = tokio::time::timeout(WAIT, view.snapshot.lock())
            .await
            .map_err(|_| snapshot_wait_error(domain.dataset_name()))?;
        let replaced = self
            .partition_domains()
            .iter()
            .filter(|partition| dataset_folder_of(&partition.folder) == Some(folder))
            .fold(0u64, |sum, partition| {
                sum.wrapping_add(partition.data_writes.state_replacements())
            });
        let shared_log = if shared_log {
            domain
                .inner
                .replica_changes
                .load(std::sync::atomic::Ordering::Acquire)
                .wrapping_add(domain.data_writes.state_replacements())
        } else {
            0
        };
        Ok(Some(
            snapshot.wrapping_add(replaced).wrapping_add(shared_log),
        ))
    }

    /// Follow partition log `domain` as one turn of its dataset's partitions
    /// (see the module documentation), and return its revision and, as
    /// [`Domain::follow_commits`] does, the oldest commit after `served`.
    pub(super) async fn follow_partition(
        &self,
        domain: &Arc<Domain>,
        served: u64,
    ) -> CatalogResult<crate::catalog::FollowedCommits> {
        let Some(dataset) = dataset_folder_of(&domain.folder) else {
            return domain.inner.take().await.follow(served).await;
        };
        let view = self.partition_view(dataset);
        let mut snapshot = tokio::time::timeout(WAIT, view.snapshot.lock())
            .await
            .map_err(|_| snapshot_wait_error(domain.dataset_name()))?;
        self.follow_resolving(domain, &mut snapshot, served).await
    }

    /// Follow every partition log of every dataset this instance opened, as a
    /// catalog opened as a replica does before it serves them, so what a crash
    /// left prepared shows from its decision on the first read.
    pub(super) async fn resolve_every_partition(&self) -> CatalogResult<()> {
        for domain in self.partition_domains() {
            let served = domain.inner.take().await.revision;
            self.follow_partition(&domain, served).await?;
        }
        Ok(())
    }

    /// Follow one partition log and resolve what it holds prepared from each
    /// transaction's decision, raising `snapshot` when what it shows of the
    /// transactions across logs may have changed. Returns its revision and
    /// the oldest commit after `served`.
    async fn follow_resolving(
        &self,
        domain: &Arc<Domain>,
        snapshot: &mut u64,
        served: u64,
    ) -> CatalogResult<crate::catalog::FollowedCommits> {
        let mut inner = domain.inner.take().await;
        let transactions_path = inner.transactions();
        for _ in 0..MAX_REREADS {
            // Raised before anything can change, so a step cancelled midway
            // still moves the number; lowered again when nothing changed.
            *snapshot += 1;
            let was_writer = !inner.is_replica();
            let followed = inner.follow(served).await?;
            if !inner.is_replica() {
                // The instance that writes a partition's log serves its own
                // state, which this step did not change.
                *snapshot -= 1;
                return Ok(followed);
            }
            // A writer whose follow found another instance's head now reads
            // what committed as a replica: any transaction may show, and what
            // that state holds prepared is served from its decision.
            let (shown, unresolved) = inner.take_shown();
            let mut changed = was_writer || shown.reread || shown.resolved;
            let mut gone = false;
            for txn in unresolved {
                match transactions::read_outcome(&self.store, &transactions_path, &txn).await? {
                    transactions::Seen::Commit => {
                        inner.serve_committed(&txn)?;
                        changed = true;
                    }
                    transactions::Seen::Abort | transactions::Seen::Undecided => {}
                    transactions::Seen::Gone => gone = true,
                }
            }
            if !changed {
                *snapshot -= 1;
            }
            if !gone {
                return Ok(inner.followed(served));
            }
        }
        Err(snapshot_unsettled_error(
            domain.dataset_name(),
            &format!(
                "the records of a write across its partitions were removed, and its log did not show the write's outcome after {MAX_REREADS} reads"
            ),
        ))
    }
}
