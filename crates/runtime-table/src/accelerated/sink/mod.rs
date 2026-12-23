/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

use datafusion::{
    catalog::TableProvider, error::DataFusionError, logical_expr::dml::InsertOp,
    physical_plan::RecordBatchStream,
};
use multi::MultiSink;
use runtime_table_partition::provider::PartitionTableProvider;
use spice_table::data_publication_api::{
    Attached, BoxError, PreparedPublication, PublicationParticipant,
};
use spice_table::{Index, IndexPublication, WriteWindow};
use std::{pin::Pin, sync::Arc};
use table::TableSink;
use util::RetryError;

use super::synchronized_table::SynchronizedTable;

pub(crate) mod multi;
pub(crate) mod table;

/// What a refresh's write carries to the dataset's own table.
#[derive(Debug, Default)]
pub struct RefreshWrite {
    /// Counts the rows the table receives but does not keep.
    pub superseded: Option<Arc<util::session_state::SupersededRows>>,
    /// Orders the copies of a key the write repeats by version, for
    /// a refresh that orders versions by `time_column`.
    pub row_versions: Option<Arc<dyn util::session_state::RowVersions>>,
    /// Commit the write's rows together once its input ends, or none of them:
    /// a refresh's, since the next refresh resumes from the rows stored.
    pub as_one_write: bool,
}

impl RefreshWrite {
    /// `state` carrying this write to the table it runs against.
    pub(crate) fn state(
        &self,
        state: &datafusion::execution::SessionState,
    ) -> datafusion::execution::SessionState {
        let state = self.shared_state(state);
        let state = match &self.superseded {
            Some(rows) => util::session_state::with_superseded_rows(&state, Arc::clone(rows)),
            None => state,
        };
        match &self.row_versions {
            Some(versions) => util::session_state::with_row_versions(&state, Arc::clone(versions)),
            None => state,
        }
    }

    /// `state` carrying what this write asks of every table it runs against,
    /// synchronized ones included: the row counts and versions are the
    /// dataset's own table's.
    pub(crate) fn shared_state(
        &self,
        state: &datafusion::execution::SessionState,
    ) -> datafusion::execution::SessionState {
        let mut state = state.clone();
        if self.as_one_write {
            state
                .config_mut()
                .set_extension(Arc::new(datafusion_dml::InsertAsOneWrite));
        }
        state
    }
}

#[derive(Debug)]
pub enum AccelerationSink {
    Table(TableSink),
    Multi(MultiSink),
}

impl AccelerationSink {
    pub fn new(table_provider: Arc<dyn TableProvider>, dataset_name: String) -> Self {
        Self::Table(TableSink::new(table_provider, dataset_name))
    }

    pub fn with_sink_indexes(self, indexes: Vec<Arc<dyn Index + Send + Sync>>) -> Self {
        match self {
            AccelerationSink::Table(sink) => {
                AccelerationSink::Table(sink.with_sink_indexes(indexes))
            }
            AccelerationSink::Multi(sink) => {
                AccelerationSink::Multi(sink.with_sink_indexes(indexes))
            }
        }
    }

    /// Declares the acceleration engine's own type rewrites, so a type the engine
    /// imposes at table creation is not reported as a stale acceleration schema.
    ///
    /// Only [`TableSink`] runs that check; [`MultiSink`] does not, so the rules have
    /// nowhere to apply there.
    pub fn with_engine_type_rewrites(
        self,
        rules: arrow_tools::type_rewrite::TypeRewriteRules,
    ) -> Self {
        match self {
            AccelerationSink::Table(sink) => {
                AccelerationSink::Table(sink.with_engine_type_rewrites(rules))
            }
            other @ AccelerationSink::Multi(_) => other,
        }
    }

    // Adds a table provider to the AccelerationSink, converting a TableSink to a MultiSink if necessary
    pub fn add_synchronized_table(&mut self, synchronized_table: SynchronizedTable) {
        match self {
            AccelerationSink::Table(table_sink) => {
                let table_provider = Arc::clone(&table_sink.table_provider);
                let sink_indexes = std::mem::take(&mut table_sink.sink_indexes);
                let multi_sink = MultiSink::new(table_provider, vec![synchronized_table])
                    .with_sink_indexes(sink_indexes);
                *self = AccelerationSink::Multi(multi_sink);
            }
            AccelerationSink::Multi(sink) => sink.add_synchronized_table(synchronized_table),
        }
    }

    pub fn synchronized_tables(&self) -> Vec<&SynchronizedTable> {
        match self {
            AccelerationSink::Table(_) => vec![],
            AccelerationSink::Multi(sink) => sink.synchronized_tables().iter().collect(),
        }
    }

    /// Write `record_batch_stream` to the acceleration, carrying `write` to the
    /// dataset's own table.
    pub async fn insert_into(
        &self,
        record_batch_stream: Pin<Box<dyn RecordBatchStream + Send>>,
        overwrite: InsertOp,
        write: &RefreshWrite,
    ) -> Result<(), RetryError<crate::accelerated::Error>> {
        match self {
            AccelerationSink::Table(sink) => {
                sink.insert_into(record_batch_stream, overwrite, write)
                    .await
            }
            AccelerationSink::Multi(sink) => {
                sink.insert_into(record_batch_stream, overwrite, write)
                    .await
            }
        }
    }
}

/// Runs [`Index::on_write_start`] for every index before a write begins, and stops at the
/// first failure from an index that declares a start failure fatal.
///
/// A failure on an index with [`Index::write_start_failure_is_fatal`] unset is best-effort:
/// it is logged and the write proceeds, because that index's start only tunes something the
/// write does not depend on. A fatal one abandons the write before any data is written — the
/// index could not prepare the state the write depends on, so writing anyway would leave the
/// index and the written rows diverged with only a `WARN` to say so.
///
/// On a fatal failure only the indexes that actually started are rolled back through
/// [`Index::on_write_failed`]: the index whose start *failed* owns its own cleanup, and the
/// ones after it were never started. This is the convention `compound_on_write_start`
/// already follows for the pair it composes.
pub(crate) async fn prepare_indexes<'a>(
    sink: &str,
    indexes: impl Iterator<Item = &'a Arc<dyn Index + Send + Sync>>,
    write_window: WriteWindow,
) -> Result<(), DataFusionError> {
    let mut started: Vec<&Arc<dyn Index + Send + Sync>> = Vec::new();

    for index in indexes {
        tracing::debug!(
            "{sink}: running on_write_start for index '{}' ({write_window:?})",
            index.name()
        );
        let Err(e) = index.on_write_start(write_window).await else {
            started.push(index);
            continue;
        };

        if !index.write_start_failure_is_fatal() {
            tracing::warn!(
                "{sink}: on_write_start failed for index '{}': {e}. Continuing with write.",
                index.name()
            );
            continue;
        }

        tracing::error!(
            "{sink}: on_write_start failed for index '{}': {e}. Abandoning the write - the index could not prepare the state the write depends on.",
            index.name()
        );
        rollback_indexes(sink, started.iter().copied()).await;
        // Carry the index name in the message rather than wrapping in
        // `DataFusionError::Context`: `find_datafusion_root` unwraps `Context` and
        // discards its description, so the name would never reach the caller.
        return Err(DataFusionError::Execution(format!(
            "Failed to prepare index '{}' before writing: {e}. The write was rejected because the index and the written rows would otherwise diverge.",
            index.name()
        )));
    }

    Ok(())
}

/// Attaches the indexes that hold a write's entries until its input ends to the table's
/// publication slot, so the table publishes them inside the flip that makes the write's rows
/// visible: a query that sees the rows through SQL then finds them through search. Keep the
/// guard for the write, and drop it before [`finalize_indexes`], which still closes every
/// window and commits whatever the table did not publish.
///
/// Answers `None`, leaving every index to publish when [`finalize_indexes`] commits it, when
/// the table is partitioned (each partition commits on its own, so no one flip covers the
/// write), when it is not an engine table, or when no index holds its entries back.
pub(crate) fn attach_publication<'a>(
    table_provider: &Arc<dyn datafusion::datasource::TableProvider>,
    indexes: impl Iterator<Item = &'a Arc<dyn Index + Send + Sync>>,
    window: WriteWindow,
) -> Option<Attached> {
    if spice_table::find_concrete::<PartitionTableProvider>(
        table_provider.as_ref(),
        spice_table::LayerWalk::Write,
    )
    .is_some()
    {
        return None;
    }
    let store = data_accelerator_api::find_engine_store(
        table_provider.as_ref(),
        spice_table::LayerWalk::Write,
    )?;
    let participants: Vec<Arc<dyn PublicationParticipant>> = indexes
        .filter(|index| index.publication(window) == IndexPublication::AfterInputEnds)
        .map(|index| {
            Arc::new(IndexParticipant(Arc::clone(index))) as Arc<dyn PublicationParticipant>
        })
        .collect();
    store.publication_slot().attach(participants)
}

/// An index as a participant in the table's publication.
#[derive(Debug)]
struct IndexParticipant(Arc<dyn Index + Send + Sync>);

#[async_trait::async_trait]
#[deny(clippy::missing_trait_methods)]
impl PublicationParticipant for IndexParticipant {
    fn name(&self) -> &'static str {
        self.0.name()
    }

    async fn prepare(&self) -> Result<Option<Box<dyn PreparedPublication>>, BoxError> {
        self.0
            .prepare_publish()
            .await
            .map_err(|error| Box::new(error) as BoxError)
    }
}

/// Runs [`Index::on_write_failed`] for every index given, so an index that opened a write
/// window can close it after the write failed.
///
/// A cleanup failure is logged rather than propagated: the write is already being reported
/// as failed, and its original cause is the error worth surfacing.
pub(crate) async fn rollback_indexes<'a>(
    sink: &str,
    indexes: impl Iterator<Item = &'a Arc<dyn Index + Send + Sync>>,
) {
    for index in indexes {
        if let Err(e) = index.on_write_failed().await {
            tracing::warn!(
                "{sink}: on_write_failed failed for index '{}': {e}. Index write state may need manual cleanup.",
                index.name()
            );
        }
    }
}

/// Builds each Cayenne table's scan view and file listing for the data a refresh
/// just wrote, so the queries the refresh releases when it completes do not all
/// stall listing the new files at once.
///
/// A partitioned table is prepared partition by partition, the ones its write just
/// created included. The write walk stops at the partitioned table, so it is resolved
/// here rather than by each sink: a sink holds the table under the layers the
/// accelerator stacks over it, and finds no partitions by downcasting it directly.
///
/// Call it last, after the index hooks: a refresh superseded by a newer request is
/// dropped mid-await, and dropping it here skips nothing the write still owes.
pub(crate) async fn prepare_tables_for_reads(
    providers: &[Arc<dyn datafusion::datasource::TableProvider>],
) {
    for provider in providers {
        if let Some(partitioned) = spice_table::find_concrete::<PartitionTableProvider>(
            provider.as_ref(),
            spice_table::LayerWalk::Write,
        ) {
            for partition in partitioned.partition_table_providers().await {
                prepare_table_for_reads(partition.as_ref()).await;
            }
        } else {
            prepare_table_for_reads(provider.as_ref()).await;
        }
    }
}

async fn prepare_table_for_reads(provider: &dyn datafusion::datasource::TableProvider) {
    if let Some(store) =
        data_accelerator_api::find_engine_store(provider, spice_table::LayerWalk::Write)
    {
        store.prepare_scan_view_for_reads().await;
    }
}

/// Runs [`Index::on_write_complete`] for every index after a successful write, and
/// reports the first failure from an index that declares a finalize failure fatal.
///
/// Every index is finalized even once one has failed — stopping early would leave
/// more indexes stale than the failure requires. A failure on an index with
/// [`Index::write_complete_failure_is_fatal`] unset is best-effort: it is logged and
/// the write still succeeds, because that index rebuilds on the next refresh. A fatal
/// one fails the write, since reporting success would let the index serve stale or
/// missing results for data the caller believes was indexed.
pub(crate) async fn finalize_indexes<'a>(
    sink: &str,
    indexes: impl Iterator<Item = &'a Arc<dyn Index + Send + Sync>>,
) -> Result<(), DataFusionError> {
    let mut fatal: Option<DataFusionError> = None;

    for index in indexes {
        tracing::debug!(
            "{sink}: running on_write_complete for index '{}'",
            index.name()
        );
        let Err(e) = index.on_write_complete().await else {
            continue;
        };

        if index.write_complete_failure_is_fatal() {
            tracing::error!(
                "{sink}: on_write_complete failed for index '{}': {e}. Failing the write - the index would otherwise be left stale while the write reported success.",
                index.name()
            );
            // Carry the index name in the message rather than wrapping in
            // `DataFusionError::Context`: `find_datafusion_root` unwraps `Context` and
            // discards its description, so the name would never reach the caller.
            fatal.get_or_insert_with(|| {
                DataFusionError::Execution(format!(
                    "Failed to finalize index '{}' after writing: {e}. The write was rejected because the index would otherwise be left stale.",
                    index.name()
                ))
            });
        } else {
            tracing::warn!(
                "{sink}: on_write_complete failed for index '{}': {e}. Index may be stale until next refresh.",
                index.name()
            );
        }
    }

    fatal.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use std::{
        any::Any,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use datafusion::error::{DataFusionError, Result as DataFusionResult};
    use runtime_datafusion::error::find_datafusion_root;

    use super::{Arc, Index, WriteWindow, finalize_indexes, prepare_indexes};

    /// An [`Index`] whose finalize outcome and fatality are configurable, recording how
    /// many times it was finalized.
    #[derive(Debug)]
    struct FinalizeIndex {
        name: &'static str,
        fails: bool,
        fatal: bool,
        finalize_calls: AtomicUsize,
    }

    impl FinalizeIndex {
        fn new(name: &'static str, fails: bool, fatal: bool) -> Arc<Self> {
            Arc::new(Self {
                name,
                fails,
                fatal,
                finalize_calls: AtomicUsize::new(0),
            })
        }

        fn finalize_calls(&self) -> usize {
            self.finalize_calls.load(Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl Index for FinalizeIndex {
        async fn prepare_publish(
            &self,
        ) -> datafusion::error::Result<Option<Box<dyn spice_table::PreparedPublication>>> {
            Ok(None)
        }

        fn publication(&self, _window: spice_table::WriteWindow) -> spice_table::IndexPublication {
            spice_table::IndexPublication::AsItWrites
        }
        fn name(&self) -> &'static str {
            self.name
        }

        fn required_columns(&self) -> Vec<String> {
            vec![]
        }

        async fn on_write_complete(&self) -> DataFusionResult<()> {
            self.finalize_calls.fetch_add(1, Ordering::SeqCst);
            if self.fails {
                return Err(DataFusionError::Execution(format!(
                    "{} could not finalize",
                    self.name
                )));
            }
            Ok(())
        }

        fn write_complete_failure_is_fatal(&self) -> bool {
            self.fatal
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    fn erase<I: Index + Send + Sync + 'static>(
        indexes: &[Arc<I>],
    ) -> Vec<Arc<dyn Index + Send + Sync>> {
        indexes
            .iter()
            .map(|i| Arc::clone(i) as Arc<dyn Index + Send + Sync>)
            .collect()
    }

    #[tokio::test]
    async fn every_index_finalizes_when_none_fail() {
        let indexes = vec![
            FinalizeIndex::new("a", false, false),
            FinalizeIndex::new("b", false, true),
        ];
        let erased = erase(&indexes);

        finalize_indexes("TestSink", erased.iter())
            .await
            .expect("no index failed to finalize");

        for index in &indexes {
            assert_eq!(index.finalize_calls(), 1, "index '{}'", index.name);
        }
    }

    #[tokio::test]
    async fn a_non_fatal_finalize_failure_leaves_the_write_successful() {
        let indexes = vec![FinalizeIndex::new("best_effort", true, false)];
        let erased = erase(&indexes);

        finalize_indexes("TestSink", erased.iter())
            .await
            .expect("a best-effort finalize failure must not fail the write");
        assert_eq!(indexes[0].finalize_calls(), 1);
    }

    /// Regression test for #12038: a fatal finalize failure must fail the write rather
    /// than let a stale index report a successful refresh.
    #[tokio::test]
    async fn a_fatal_finalize_failure_fails_the_write() {
        let indexes = vec![FinalizeIndex::new("full_text", true, true)];
        let erased = erase(&indexes);

        let err = finalize_indexes("TestSink", erased.iter())
            .await
            .expect_err("a fatal finalize failure must fail the write");

        let message = err.to_string();
        assert!(
            message.contains("Failed to finalize index 'full_text'"),
            "error should name the index that failed: {message}"
        );
        assert!(
            message.contains("full_text could not finalize"),
            "error should keep the index's own message: {message}"
        );
    }

    /// The reported error must survive `find_datafusion_root`, which the sinks apply via
    /// `retry_from_df_error` — a `DataFusionError::Context` wrapper would have its
    /// description discarded there, losing the index name before the caller sees it.
    #[tokio::test]
    async fn the_reported_error_keeps_the_index_name_through_find_datafusion_root() {
        let indexes = vec![FinalizeIndex::new("full_text", true, true)];
        let erased = erase(&indexes);

        let err = finalize_indexes("TestSink", erased.iter())
            .await
            .expect_err("a fatal finalize failure must fail the write");

        let rooted = find_datafusion_root(err).to_string();
        assert!(
            rooted.contains("Failed to finalize index 'full_text'"),
            "the index name must survive root-cause unwrapping: {rooted}"
        );
    }

    /// A fatal failure must not short-circuit the loop: the indexes after it still need
    /// their finalize, or the failure leaves more indexes stale than it has to.
    #[tokio::test]
    async fn a_fatal_failure_still_finalizes_the_remaining_indexes() {
        let indexes = vec![
            FinalizeIndex::new("fatal_first", true, true),
            FinalizeIndex::new("best_effort", true, false),
            FinalizeIndex::new("healthy", false, false),
        ];
        let erased = erase(&indexes);

        finalize_indexes("TestSink", erased.iter())
            .await
            .expect_err("a fatal finalize failure must fail the write");

        for index in &indexes {
            assert_eq!(index.finalize_calls(), 1, "index '{}'", index.name);
        }
    }

    #[tokio::test]
    async fn the_first_fatal_failure_is_the_reported_one() {
        let indexes = vec![
            FinalizeIndex::new("best_effort", true, false),
            FinalizeIndex::new("fatal_first", true, true),
            FinalizeIndex::new("fatal_second", true, true),
        ];
        let erased = erase(&indexes);

        let err = finalize_indexes("TestSink", erased.iter())
            .await
            .expect_err("a fatal finalize failure must fail the write");

        let message = err.to_string();
        assert!(
            message.contains("fatal_first"),
            "the first fatal failure should be reported: {message}"
        );
        assert!(
            !message.contains("fatal_second"),
            "a later fatal failure must not replace the first: {message}"
        );
    }

    /// An [`Index`] whose start outcome and start-fatality are configurable, recording how
    /// many times it was started and rolled back.
    #[derive(Debug)]
    struct StartIndex {
        name: &'static str,
        fails: bool,
        fatal: bool,
        start_calls: AtomicUsize,
        rollback_calls: AtomicUsize,
    }

    impl StartIndex {
        fn new(name: &'static str, fails: bool, fatal: bool) -> Arc<Self> {
            Arc::new(Self {
                name,
                fails,
                fatal,
                start_calls: AtomicUsize::new(0),
                rollback_calls: AtomicUsize::new(0),
            })
        }

        fn start_calls(&self) -> usize {
            self.start_calls.load(Ordering::SeqCst)
        }

        fn rollback_calls(&self) -> usize {
            self.rollback_calls.load(Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl Index for StartIndex {
        async fn prepare_publish(
            &self,
        ) -> datafusion::error::Result<Option<Box<dyn spice_table::PreparedPublication>>> {
            Ok(None)
        }

        fn publication(&self, _window: spice_table::WriteWindow) -> spice_table::IndexPublication {
            spice_table::IndexPublication::AsItWrites
        }
        fn name(&self) -> &'static str {
            self.name
        }

        fn required_columns(&self) -> Vec<String> {
            vec![]
        }

        async fn on_write_start(&self, _window: WriteWindow) -> DataFusionResult<()> {
            self.start_calls.fetch_add(1, Ordering::SeqCst);
            if self.fails {
                return Err(DataFusionError::Execution(format!(
                    "{} could not prepare",
                    self.name
                )));
            }
            Ok(())
        }

        async fn on_write_failed(&self) -> DataFusionResult<()> {
            self.rollback_calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn write_start_failure_is_fatal(&self) -> bool {
            self.fatal
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    #[tokio::test]
    async fn every_index_starts_when_none_fail() {
        let indexes = vec![
            StartIndex::new("a", false, false),
            StartIndex::new("b", false, true),
        ];
        let erased = erase(&indexes);

        prepare_indexes("TestSink", erased.iter(), WriteWindow::Append)
            .await
            .expect("no index failed to start");

        for index in &indexes {
            assert_eq!(index.start_calls(), 1, "index '{}'", index.name);
            assert_eq!(index.rollback_calls(), 0, "index '{}'", index.name);
        }
    }

    /// A best-effort start failure keeps today's behavior: the write proceeds, and the
    /// indexes after the failing one are still started.
    #[tokio::test]
    async fn a_non_fatal_start_failure_leaves_the_write_successful() {
        let indexes = vec![
            StartIndex::new("best_effort", true, false),
            StartIndex::new("healthy", false, false),
        ];
        let erased = erase(&indexes);

        prepare_indexes("TestSink", erased.iter(), WriteWindow::Append)
            .await
            .expect("a best-effort start failure must not fail the write");

        for index in &indexes {
            assert_eq!(index.start_calls(), 1, "index '{}'", index.name);
            assert_eq!(index.rollback_calls(), 0, "index '{}'", index.name);
        }
    }

    /// Regression test for #12421: a fatal start failure must fail the write rather than
    /// write the rows anyway and leave the index unable to reflect them.
    #[tokio::test]
    async fn a_fatal_start_failure_fails_the_write() {
        let indexes = vec![StartIndex::new("full_text", true, true)];
        let erased = erase(&indexes);

        let err = prepare_indexes("TestSink", erased.iter(), WriteWindow::Append)
            .await
            .expect_err("a fatal start failure must fail the write");

        let message = err.to_string();
        assert!(
            message.contains("Failed to prepare index 'full_text'"),
            "error should name the index that failed: {message}"
        );
        assert!(
            message.contains("full_text could not prepare"),
            "error should keep the index's own message: {message}"
        );
    }

    /// The reported error must survive `find_datafusion_root`, which the sinks apply via
    /// `retry_from_df_error` — a `DataFusionError::Context` wrapper would have its
    /// description discarded there, losing the index name before the caller sees it.
    #[tokio::test]
    async fn the_reported_start_error_keeps_the_index_name_through_find_datafusion_root() {
        let indexes = vec![StartIndex::new("full_text", true, true)];
        let erased = erase(&indexes);

        let err = prepare_indexes("TestSink", erased.iter(), WriteWindow::Append)
            .await
            .expect_err("a fatal start failure must fail the write");

        let rooted = find_datafusion_root(err).to_string();
        assert!(
            rooted.contains("Failed to prepare index 'full_text'"),
            "the index name must survive root-cause unwrapping: {rooted}"
        );
    }

    /// A fatal start failure rolls back exactly the indexes that opened a window: the one
    /// whose start failed owns its own cleanup, and the ones after it were never started.
    #[tokio::test]
    async fn a_fatal_start_failure_rolls_back_only_the_indexes_that_started() {
        let indexes = vec![
            StartIndex::new("started", false, false),
            StartIndex::new("best_effort_failed", true, false),
            StartIndex::new("fatal", true, true),
            StartIndex::new("never_started", false, false),
        ];
        let erased = erase(&indexes);

        prepare_indexes("TestSink", erased.iter(), WriteWindow::Append)
            .await
            .expect_err("a fatal start failure must fail the write");

        assert_eq!(indexes[0].start_calls(), 1, "the healthy index starts");
        assert_eq!(indexes[0].rollback_calls(), 1, "and is rolled back");

        assert_eq!(indexes[1].start_calls(), 1, "the best-effort index starts");
        assert_eq!(
            indexes[1].rollback_calls(),
            0,
            "an index whose own start failed owns its cleanup"
        );

        assert_eq!(indexes[2].start_calls(), 1, "the fatal index starts");
        assert_eq!(
            indexes[2].rollback_calls(),
            0,
            "the index whose start failed owns its cleanup"
        );

        assert_eq!(
            indexes[3].start_calls(),
            0,
            "a fatal failure stops before starting the remaining indexes"
        );
        assert_eq!(
            indexes[3].rollback_calls(),
            0,
            "an index that never started must not be rolled back"
        );
    }
}
