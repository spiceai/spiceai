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

//! The refresh a dataset owes: one that was requested and has not ended.
//!
//! A request over HTTP or a `refresh_cron` tick is not repeated by anything, so the
//! refresh is recorded with the dataset's checkpoint before the request is accepted. The
//! record goes when the refresh ends, completed or failed. It stays when the refresh is
//! cut off, because this instance lost the dataset's writer lease or its process ended,
//! and the next table to write the dataset, here or on another instance, runs the refresh
//! again.

use std::{sync::Arc, time::Duration};

use arrow::datatypes::SchemaRef;
use datafusion::common::TableReference;
use runtime_acceleration::dataset_checkpoint::{
    DatasetCheckpointer, OwedRefresh, OwedRefreshStore, Result,
};
use tokio::sync::Mutex;

use super::{
    refresh::{InvalidRefreshOverrides, RefreshOverrides},
    refresh_completion::RefreshRequestId,
};

/// How often a requested refresh is started before it is given up, so that one that ends
/// the process does not end it at every start.
const MAX_ATTEMPTS: u32 = 3;

/// Tells a recorded refresh from one recorded later in its place.
pub(crate) type OwedTicket = u64;

/// A refresh asked for through a table's refresh trigger.
#[derive(Default)]
pub struct RequestedRefresh {
    pub(crate) overrides: Option<RefreshOverrides>,
    /// Its record, when it has one.
    pub(crate) owed: Option<OwedTicket>,
    /// Kept until the refresh starts, or until the request waits out a jitter.
    pub(crate) arrival: Option<Arrival>,
}

impl From<Option<RefreshOverrides>> for RequestedRefresh {
    fn from(overrides: Option<RefreshOverrides>) -> Self {
        Self {
            overrides,
            ..Self::default()
        }
    }
}

/// The requests whose refresh has not started, and how to report the refresh that completed
/// meanwhile.
#[derive(Default)]
struct Arrivals {
    waiting: usize,
    completed: Option<Box<dyn FnOnce() + Send>>,
    /// The last requested refresh that started.
    started: RefreshRequestId,
}

/// A request, from its arrival until its refresh starts or it is refused.
///
/// The refresh it asks for replaces one that runs, so one that completes in the meantime is
/// not reported: a caller that waits for the dataset's last refresh to change would take it
/// for the one it asked for.
pub(crate) struct Arrival(Arc<parking_lot::Mutex<Arrivals>>);

impl Arrival {
    /// The requested refresh starts as `request` and replaces the one that ran, so one that
    /// completed before it is not reported.
    pub(crate) fn started(self, request: RefreshRequestId) {
        let mut arrivals = self.0.lock();
        arrivals.started = request;
        arrivals.completed = None;
    }
}

impl Drop for Arrival {
    fn drop(&mut self) {
        let mut arrivals = self.0.lock();
        arrivals.waiting -= 1;
        if arrivals.waiting == 0
            && let Some(report) = arrivals.completed.take()
        {
            report();
        }
    }
}

/// Records the refresh a dataset owes.
pub struct OwedRefreshes {
    dataset_name: TableReference,
    checkpointer: Arc<dyn DatasetCheckpointer>,
    /// Held across each write, so the record is always the refresh in here.
    state: Mutex<State>,
    arrivals: Arc<parking_lot::Mutex<Arrivals>>,
}

#[derive(Default)]
struct State {
    last_ticket: OwedTicket,
    owed: Option<(OwedTicket, OwedRefresh)>,
}

impl State {
    fn owe(&mut self, refresh: OwedRefresh) -> OwedTicket {
        self.last_ticket += 1;
        self.owed = Some((self.last_ticket, refresh));
        self.last_ticket
    }

    /// The refresh still owed once a run for `ticket` ended.
    fn still_owed(&self, ticket: Option<OwedTicket>) -> Option<&OwedRefresh> {
        self.owed
            .as_ref()
            .filter(|(owed, _)| Some(*owed) != ticket)
            .map(|(_, refresh)| refresh)
    }

    /// Forgets the refresh recorded as `ticket`. Returns whether it was still owed.
    fn settle(&mut self, ticket: Option<OwedTicket>) -> bool {
        self.owed
            .take_if(|(owed, _)| Some(*owed) == ticket)
            .is_some()
    }
}

impl OwedRefreshes {
    pub(crate) fn new(
        dataset_name: TableReference,
        checkpointer: Arc<dyn DatasetCheckpointer>,
    ) -> Self {
        Self {
            dataset_name,
            checkpointer,
            state: Mutex::default(),
            arrivals: Arc::default(),
        }
    }

    /// Announces a request that is about to be recorded.
    pub(crate) fn arrive(&self) -> Arrival {
        self.arrivals.lock().waiting += 1;
        Arrival(Arc::clone(&self.arrivals))
    }

    /// Reports the completed refresh `request`, unless a requested one replaces it.
    pub(crate) fn completed(
        &self,
        request: RefreshRequestId,
        report: impl FnOnce() + Send + 'static,
    ) {
        let mut arrivals = self.arrivals.lock();
        if request < arrivals.started {
            return;
        }
        if arrivals.waiting == 0 {
            report();
        } else {
            arrivals.completed = Some(Box::new(report));
        }
    }

    /// `None` when the dataset's checkpoint keeps no such record.
    fn store(&self) -> Option<&dyn OwedRefreshStore> {
        self.checkpointer.owed_refreshes()
    }

    /// Records a requested refresh, in place of one recorded before it: the new request
    /// also replaces that one's run.
    pub(crate) async fn record(
        &self,
        overrides: Option<&RefreshOverrides>,
    ) -> Result<Option<OwedTicket>> {
        let Some(store) = self.store() else {
            return Ok(None);
        };
        let owed = OwedRefresh {
            refresh_sql: overrides.and_then(|overrides| overrides.sql.clone()),
            refresh_mode: overrides.and_then(|overrides| overrides.mode),
            attempts: 1,
            ..OwedRefresh::default()
        };
        let mut state = self.state.lock().await;
        store.set_owed_refresh(Some(&owed)).await?;
        Ok(Some(state.owe(owed)))
    }

    /// The refresh a table that starts writing the dataset has to run again, with
    /// [`Self::start_again`]. One that was started [`MAX_ATTEMPTS`] times, or that `check`
    /// refuses because the dataset's configuration changed, is given up.
    pub(crate) async fn resume(
        &self,
        check: impl FnOnce(&RefreshOverrides) -> std::result::Result<(), InvalidRefreshOverrides>,
    ) -> Option<RequestedRefresh> {
        let store = self.store()?;
        let dataset_name = &self.dataset_name;
        let mut state = self.state.lock().await;
        let owed = match store.owed_refresh().await {
            Ok(owed) => owed?,
            Err(error) => {
                tracing::warn!(
                    "Failed to read whether '{dataset_name}' has a requested refresh to run again, so none is run. Request the refresh again if '{dataset_name}' is not up to date. Cause: {error}"
                );
                return None;
            }
        };
        let overrides = RefreshOverrides {
            sql: owed.refresh_sql.clone(),
            mode: owed.refresh_mode,
            max_jitter: Some(Duration::ZERO),
        };
        let given_up = if owed.attempts >= MAX_ATTEMPTS {
            Some(format!(
                "it was started {} times and cut off each time, by a change of the instance that writes '{dataset_name}' or by the end of the process. Find out what ended them, then request the refresh again",
                owed.attempts
            ))
        } else {
            check(&overrides).err().map(|error| {
                format!("the configuration of '{dataset_name}' no longer allows it: {error}")
            })
        };
        if let Some(reason) = given_up {
            tracing::error!(
                "The refresh requested for '{dataset_name}' did not finish and is not run again: {reason}"
            );
            if let Err(error) = store.set_owed_refresh(None).await {
                self.warn_not_removed(error.as_ref());
            }
            return None;
        }
        Some(RequestedRefresh {
            overrides: Some(overrides),
            owed: Some(state.owe(owed)),
            arrival: None,
        })
    }

    /// Counts an attempt of the refresh [`Self::resume`] returned, right before it starts. One
    /// recorded since runs in its place, with its own count.
    pub(crate) async fn start_again(&self, ticket: OwedTicket) {
        let dataset_name = &self.dataset_name;
        let mut state = self.state.lock().await;
        let (Some(store), Some((_, owed))) = (
            self.store(),
            state.owed.as_mut().filter(|(owed, _)| *owed == ticket),
        ) else {
            return;
        };
        owed.attempts += 1;
        tracing::info!(
            "Running the refresh requested for '{dataset_name}' again, because it was cut off before it finished (attempt {} of {MAX_ATTEMPTS})",
            owed.attempts
        );
        if let Err(error) = store.set_owed_refresh(Some(owed)).await {
            tracing::warn!(
                "Failed to count another attempt of the refresh requested for '{dataset_name}', so it may be started more than {MAX_ATTEMPTS} times. Cause: {error}"
            );
        }
    }

    /// Removes the record of a refresh that ended without a checkpoint. One recorded since
    /// stays.
    pub(crate) async fn settle(&self, ticket: OwedTicket) {
        let Some(store) = self.store() else {
            return;
        };
        let mut state = self.state.lock().await;
        if state.settle(Some(ticket))
            && let Err(error) = store.set_owed_refresh(None).await
        {
            self.warn_not_removed(error.as_ref());
        }
    }

    /// Checkpoints a completed refresh, and removes the record of the request it ran for, if
    /// any, in the same write. One recorded since stays.
    pub(crate) async fn checkpoint(
        &self,
        schema: &SchemaRef,
        refresh_sql: Option<&str>,
        ran_for: Option<OwedTicket>,
    ) -> Result<()> {
        let Some(store) = self.store() else {
            return self.checkpointer.checkpoint(schema, refresh_sql).await;
        };
        let mut state = self.state.lock().await;
        store
            .checkpoint_with_owed_refresh(schema, refresh_sql, state.still_owed(ran_for))
            .await?;
        state.settle(ran_for);
        Ok(())
    }

    fn warn_not_removed(&self, error: &(dyn std::error::Error + Send + Sync)) {
        tracing::warn!(
            "Failed to remove the record of a refresh of '{}' that ended, so the refresh may run once more when the dataset is next opened. Cause: {error}",
            self.dataset_name
        );
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::atomic::{AtomicBool, AtomicU32, Ordering},
        time::SystemTime,
    };

    use arrow::{
        array::{Int64Array, RecordBatch},
        datatypes::{DataType, Field, Schema},
    };
    use data_components::arrow::write::MemTable;
    use datafusion::{
        catalog::Session, datasource::TableProvider, error::DataFusionError,
        logical_expr::TableType, physical_plan::ExecutionPlan, prelude::Expr,
    };
    use runtime_component::dataset::{
        TimeFormat,
        acceleration::{RefreshMode, RefreshOnStartup},
    };
    use tokio::{runtime::Handle, sync::watch};

    use super::*;
    use crate::{
        accelerated::{
            AcceleratedTable, Builder, Error,
            drain_tests::writer,
            refresh::{AccelerationRefreshMode, Refresh, Refresher},
            refresh_completion::{RefreshCompletion, RefreshCompletionOutcome},
        },
        federated::FederatedTable,
    };

    /// What the state location of one loaded dataset keeps, whichever table writes it.
    #[derive(Default)]
    struct Location {
        owed: parking_lot::Mutex<Option<OwedRefresh>>,
        checkpoints: AtomicU32,
        unwritable: AtomicBool,
        /// While `true`, a write of the record alone waits.
        stalled: watch::Sender<bool>,
    }

    impl Location {
        fn owing(owed: OwedRefresh) -> Arc<Self> {
            Arc::new(Self {
                owed: parking_lot::Mutex::new(Some(owed)),
                ..Self::default()
            })
        }

        fn owed(&self) -> Option<OwedRefresh> {
            self.owed.lock().clone()
        }

        fn write(&self, owed: Option<&OwedRefresh>) -> Result<()> {
            if self.unwritable.load(Ordering::SeqCst) {
                return Err("the state location refused the write".into());
            }
            *self.owed.lock() = owed.cloned();
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl DatasetCheckpointer for Location {
        async fn exists(&self) -> bool {
            true
        }

        async fn checkpoint(&self, _schema: &SchemaRef, _refresh_sql: Option<&str>) -> Result<()> {
            self.checkpoints.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn get_schema(&self) -> Result<Option<SchemaRef>> {
            Ok(None)
        }

        async fn get_refresh_sql(&self) -> Result<Option<String>> {
            Ok(None)
        }

        async fn last_checkpoint_time(&self) -> Result<Option<SystemTime>> {
            Ok(Some(SystemTime::now()))
        }

        async fn set_schema(&self, _schema: &SchemaRef) -> Result<()> {
            Ok(())
        }

        async fn record_schema(&self, _schema: &SchemaRef) -> Result<()> {
            Ok(())
        }

        async fn delete(&self) -> Result<()> {
            Ok(())
        }

        fn owed_refreshes(&self) -> Option<&dyn OwedRefreshStore> {
            Some(self)
        }
    }

    #[async_trait::async_trait]
    impl OwedRefreshStore for Location {
        async fn owed_refresh(&self) -> Result<Option<OwedRefresh>> {
            Ok(self.owed())
        }

        async fn set_owed_refresh(&self, owed: Option<&OwedRefresh>) -> Result<()> {
            let _ = self.stalled.subscribe().wait_for(|stalled| !*stalled).await;
            self.write(owed)?;
            // The answer to a write comes after it.
            tokio::task::yield_now().await;
            Ok(())
        }

        async fn checkpoint_with_owed_refresh(
            &self,
            _schema: &SchemaRef,
            _refresh_sql: Option<&str>,
            owed: Option<&OwedRefresh>,
        ) -> Result<()> {
            self.write(owed)?;
            self.checkpoints.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    /// A source of one row. A read of it waits for `open`, then fails if `fails`.
    #[derive(Debug)]
    struct Source {
        rows: MemTable,
        reads: AtomicU32,
        open: watch::Sender<bool>,
        fails: AtomicBool,
    }

    impl Source {
        fn new(open: bool) -> Arc<Self> {
            let rows = RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(vec![1]))])
                .expect("one row");
            Arc::new(Self {
                rows: MemTable::try_new(schema(), vec![vec![rows]]).expect("source rows"),
                reads: AtomicU32::new(0),
                open: watch::Sender::new(open),
                fails: AtomicBool::new(false),
            })
        }

        fn reads(&self) -> u32 {
            self.reads.load(Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl TableProvider for Source {
        fn schema(&self) -> SchemaRef {
            schema()
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            state: &dyn Session,
            projection: Option<&[usize]>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            let _ = self.open.subscribe().wait_for(|open| *open).await;
            if self.fails.load(Ordering::SeqCst) {
                return Err(DataFusionError::Execution("the source went away".into()));
            }
            self.rows.scan(state, projection, filters, limit).await
        }
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
    }

    /// The table of an instance that opens the loaded dataset at `location`, and what stops
    /// its writes.
    async fn open(
        location: &Arc<Location>,
        source: &Arc<Source>,
        mode: RefreshMode,
    ) -> (AcceleratedTable, watch::Sender<bool>) {
        open_with(location, source, mode, RefreshOnStartup::Auto).await
    }

    async fn open_with(
        location: &Arc<Location>,
        source: &Arc<Source>,
        mode: RefreshMode,
        on_startup: RefreshOnStartup,
    ) -> (AcceleratedTable, watch::Sender<bool>) {
        let status = runtime_status::RuntimeStatus::new();
        open_reporting(location, source, mode, on_startup, status).await
    }

    async fn open_reporting(
        location: &Arc<Location>,
        source: &Arc<Source>,
        mode: RefreshMode,
        on_startup: RefreshOnStartup,
        status: Arc<runtime_status::RuntimeStatus>,
    ) -> (AcceleratedTable, watch::Sender<bool>) {
        let (stop, writes) = watch::channel(true);
        let accelerator = MemTable::try_new(schema(), vec![vec![]]).expect("accelerator");
        let mut refresh = Refresh::new(mode).with_retry(false, None);
        if mode == RefreshMode::Append {
            refresh = refresh
                .time_column("id".to_string())
                .time_format(TimeFormat::UnixSeconds);
        }
        let mut builder = Builder::new(
            status,
            TableReference::bare("orders"),
            Arc::new(FederatedTable::new_unchecked(Arc::clone(source) as _)),
            "test".to_string(),
            Arc::new(accelerator),
            refresh,
            Handle::current(),
        );
        builder
            .checkpointer(Arc::clone(location) as _)
            .initial_load_complete(true)
            .refresh_on_startup(on_startup)
            .shared(writer(writes));
        (builder.build().await.expect("the table opens"), stop)
    }

    async fn eventually(what: &str, holds: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !holds() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{what}"));
    }

    fn overrides(sql: &str) -> RefreshOverrides {
        RefreshOverrides {
            sql: Some(sql.to_string()),
            mode: Some(RefreshMode::Append),
            max_jitter: Some(Duration::from_secs(3600)),
        }
    }

    fn owed(location: &Arc<Location>) -> OwedRefreshes {
        OwedRefreshes::new(TableReference::bare("orders"), Arc::clone(location) as _)
    }

    /// The refresh runs as it was requested, but at once: its jitter spread the load of the
    /// request, which was served before.
    #[tokio::test]
    async fn a_refresh_cut_off_is_started_three_times_and_then_given_up() {
        let location = Arc::new(Location::default());
        let requested = overrides("SELECT id FROM orders");
        owed(&location)
            .record(Some(&requested))
            .await
            .expect("recorded");

        for attempt in 2..=MAX_ATTEMPTS {
            let owed = owed(&location);
            // Twice, as when the first table fails to open: that is no attempt.
            owed.resume(|_| Ok(())).await.expect("resumed");
            let resumed = owed.resume(|_| Ok(())).await.expect("resumed");
            let overrides = resumed.overrides.expect("the overrides of the request");
            assert_eq!(overrides.sql, requested.sql);
            assert_eq!(overrides.mode, requested.mode);
            assert_eq!(overrides.max_jitter, Some(Duration::ZERO));
            owed.start_again(resumed.owed.expect("a ticket")).await;
            assert_eq!(location.owed().map(|owed| owed.attempts), Some(attempt));
        }
        assert!(
            owed(&location).resume(|_| Ok(())).await.is_none(),
            "a refresh cut off {MAX_ATTEMPTS} times is given up"
        );
        assert_eq!(location.owed(), None, "and is no longer owed");
    }

    #[tokio::test]
    async fn a_refresh_the_configuration_no_longer_allows_is_given_up() {
        let location = Arc::new(Location::default());
        owed(&location)
            .record(Some(&overrides("SELECT id FROM orders")))
            .await
            .expect("recorded");
        let refused = owed(&location)
            .resume(|_| Err(InvalidRefreshOverrides::AppendRequiresTimeColumnOrPrimaryKey))
            .await;
        assert!(refused.is_none());
        assert_eq!(location.owed(), None);
    }

    /// A refresh that ends takes only the record of its own request with it.
    #[tokio::test]
    async fn a_request_recorded_since_stays_when_an_older_refresh_ends() {
        let location = Arc::new(Location::default());
        let owed = owed(&location);
        let older = owed.record(None).await.expect("recorded");
        let newer = owed
            .record(Some(&overrides("SELECT id FROM orders")))
            .await
            .expect("recorded");
        let recorded = location.owed();
        assert!(recorded.is_some());

        owed.checkpoint(&schema(), None, older)
            .await
            .expect("write");
        assert_eq!(location.owed(), recorded, "an older refresh completed");
        owed.checkpoint(&schema(), None, None).await.expect("write");
        assert_eq!(
            location.owed(),
            recorded,
            "a refresh nobody requested completed"
        );
        owed.settle(older.expect("a ticket")).await;
        assert_eq!(location.owed(), recorded, "an older refresh failed");
        owed.checkpoint(&schema(), None, newer)
            .await
            .expect("write");
        assert_eq!(location.owed(), None, "the refresh completed");
    }

    /// A requested refresh is owed until it completes or fails. One that is cut off, or that
    /// fails once the instance stopped writing the dataset, stays owed.
    #[tokio::test]
    async fn a_requested_refresh_is_owed_until_it_ends() {
        #[derive(Debug, PartialEq)]
        enum Ends {
            Completes,
            Fails,
            CutOff,
        }
        for ends in [Ends::Completes, Ends::Fails, Ends::CutOff] {
            let location = Arc::new(Location::default());
            let source = Source::new(false);
            let (table, stop) = open(&location, &source, RefreshMode::Full).await;
            table.trigger_refresh(None).await.expect("accepted");
            assert_eq!(
                location.owed(),
                Some(OwedRefresh {
                    attempts: 1,
                    ..OwedRefresh::default()
                }),
                "recorded before the request is answered"
            );
            eventually("the refresh starts", || source.reads() == 1).await;

            source
                .fails
                .store(ends != Ends::Completes, Ordering::SeqCst);
            if ends == Ends::CutOff {
                stop.send_replace(false);
            }
            source.open.send_replace(true);
            if ends == Ends::CutOff {
                // Long enough for the refresh to fail, and for its end to be handled.
                tokio::time::sleep(Duration::from_millis(300)).await;
                assert!(location.owed().is_some(), "a refresh cut off stays owed");
            } else {
                eventually(&format!("{ends:?}: no longer owed"), || {
                    location.owed().is_none()
                })
                .await;
            }
            assert_eq!(
                location.checkpoints.load(Ordering::SeqCst),
                u32::from(ends == Ends::Completes),
                "{ends:?}: a completed refresh is checkpointed, once"
            );
        }
    }

    /// A refresh that fails after its instance stopped writing the dataset may have failed for
    /// that, so it stays owed. This refresher is not aborted when the writes stop, as a table
    /// aborts its own, so the failure is always handled.
    #[tokio::test]
    async fn a_refresh_that_fails_without_the_writer_role_stays_owed() {
        for still_writes in [true, false] {
            let location = Arc::new(Location::default());
            let source = Source::new(false);
            source.fails.store(true, Ordering::SeqCst);
            let (role, writes) = watch::channel(true);
            let completion = RefreshCompletion::new();
            let mut refresher = Refresher::new(
                runtime_status::RuntimeStatus::new(),
                TableReference::bare("orders"),
                Arc::new(FederatedTable::new_unchecked(Arc::clone(&source) as _)),
                None,
                Arc::new(tokio::sync::RwLock::new(
                    Refresh::new(RefreshMode::Full).with_retry(false, None),
                )),
                Arc::new(MemTable::try_new(schema(), vec![vec![]]).expect("accelerator")),
                None,
                None,
                Handle::current(),
                Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
            );
            refresher
                .checkpointer(Some(Arc::clone(&location) as _))
                .with_writes(Some(writes))
                .set_initial_load_completed(true);
            refresher.with_refresh_completion(completion.clone());
            let (trigger, requests) = tokio::sync::mpsc::channel(1);
            let _refresh = refresher
                .start(AccelerationRefreshMode::Full(requests))
                .await
                .expect("the refresher starts");
            let owed = refresher.owed_refreshes().expect("a checkpoint");
            let owed = owed.record(None).await.expect("recorded");
            let ended = completion.next();
            trigger
                .send(RequestedRefresh {
                    owed,
                    ..RequestedRefresh::default()
                })
                .await
                .expect("requested");
            eventually("the refresh starts", || source.reads() == 1).await;
            if !still_writes {
                role.send_replace(false);
            }
            source.open.send_replace(true);
            if still_writes {
                eventually("a failed refresh is no longer owed", || {
                    location.owed().is_none()
                })
                .await;
            } else {
                let _ = tokio::time::timeout(Duration::from_secs(1), ended.wait()).await;
                tokio::time::sleep(Duration::from_millis(100)).await;
                assert!(location.owed().is_some());
            }
        }
    }

    #[tokio::test]
    async fn the_next_table_to_write_the_dataset_runs_the_owed_refresh() {
        let cut_off = |attempts| OwedRefresh {
            attempts,
            ..OwedRefresh::default()
        };
        let location = Location::owing(cut_off(1));
        let source = Source::new(true);
        let (_table, _stop) = open(&location, &source, RefreshMode::Full).await;
        eventually("the owed refresh completes", || location.owed().is_none()).await;
        assert_eq!(source.reads(), 1);

        let given_up = Location::owing(cut_off(MAX_ATTEMPTS));
        let nothing_owed = Arc::new(Location::default());
        for location in [given_up, nothing_owed] {
            let source = Source::new(true);
            let (_table, _stop) = open(&location, &source, RefreshMode::Full).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(
                source.reads(),
                0,
                "nothing is owed, and the dataset is loaded"
            );
            assert_eq!(location.owed(), None);
        }
    }

    /// The refresh owed was requested before the start, so it runs before the one the start
    /// has due. A full refresh that is due ends the request too.
    #[tokio::test]
    async fn the_owed_refresh_runs_before_the_one_due_at_the_start() {
        let reload = || {
            Location::owing(OwedRefresh {
                refresh_mode: Some(RefreshMode::Full),
                attempts: 1,
                ..OwedRefresh::default()
            })
        };
        for (mode, on_startup, refreshes) in [
            (RefreshMode::Append, RefreshOnStartup::Auto, 2),
            (RefreshMode::Full, RefreshOnStartup::Always, 1),
        ] {
            let location = reload();
            let source = Source::new(false);
            let (_table, _stop) = open_with(&location, &source, mode, on_startup).await;
            eventually("a refresh starts", || source.reads() == 1).await;
            assert_eq!(
                location.owed().map(|owed| owed.attempts),
                Some(2),
                "{mode:?}: owed until it ends"
            );
            source.open.send_replace(true);
            eventually(&format!("{mode:?}: {refreshes} refreshes complete"), || {
                location.checkpoints.load(Ordering::SeqCst) == refreshes
            })
            .await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(
                location.checkpoints.load(Ordering::SeqCst),
                refreshes,
                "{mode:?}"
            );
            assert_eq!(location.owed(), None, "{mode:?}");
        }
    }

    /// A caller that goes away while its refresh is recorded has requested it all the same.
    #[tokio::test]
    async fn a_recorded_refresh_starts_without_its_caller() {
        let location = Arc::new(Location::default());
        let source = Source::new(true);
        let (table, _stop) = open(&location, &source, RefreshMode::Full).await;
        {
            let mut request = Box::pin(table.trigger_refresh(None));
            assert!(futures::poll!(request.as_mut()).is_pending());
        }
        eventually("the refresh completes", || {
            location.checkpoints.load(Ordering::SeqCst) == 1
        })
        .await;
        assert_eq!(location.owed(), None);
    }

    #[tokio::test]
    async fn a_refresh_that_cannot_be_recorded_is_refused() {
        let location = Arc::new(Location::default());
        let source = Source::new(true);
        let (table, _stop) = open(&location, &source, RefreshMode::Full).await;
        location.unwritable.store(true, Ordering::SeqCst);
        let refused = table.trigger_refresh(None).await;
        assert!(
            matches!(&refused, Err(Error::RefreshNotRecorded { source }) if source.to_string().contains("refused the write")),
            "{refused:?}"
        );
        location.unwritable.store(false, Ordering::SeqCst);
        table.trigger_refresh(None).await.expect("accepted");
        eventually("the accepted refresh completes", || {
            location.checkpoints.load(Ordering::SeqCst) == 1
        })
        .await;
        assert_eq!(source.reads(), 1, "the refused refresh never started");
    }

    /// A caller that waits for the dataset's last refresh to change must not take a refresh
    /// that completes while its request is recorded for the one it asked for.
    #[tokio::test]
    async fn a_refresh_that_completes_while_a_request_is_recorded_is_not_reported() {
        for refused in [false, true] {
            let location = Arc::new(Location::default());
            let source = Source::new(false);
            let status = runtime_status::RuntimeStatus::new();
            let (table, _stop) = open_reporting(
                &location,
                &source,
                RefreshMode::Full,
                RefreshOnStartup::Auto,
                Arc::clone(&status),
            )
            .await;
            let reported = || {
                status
                    .dataset_freshness(&TableReference::bare("orders"))
                    .last_refresh
            };
            // The table reports the time of its checkpoint when it opens.
            let at_open = reported();
            let completion = table.refresher().refresh_completion().expect("completions");
            let first = completion.next();
            table.trigger_refresh(None).await.expect("accepted");
            eventually("the first refresh starts", || source.reads() == 1).await;

            location.stalled.send_replace(true);
            let mut request = Box::pin(table.trigger_refresh(None));
            assert!(futures::poll!(request.as_mut()).is_pending());
            source.open.send_replace(true);
            assert_eq!(first.wait().await, RefreshCompletionOutcome::Answered);
            source.open.send_replace(false);
            assert_eq!(reported(), at_open, "a request waits for its record");

            location.unwritable.store(refused, Ordering::SeqCst);
            location.stalled.send_replace(false);
            let answer = request.await;
            assert_eq!(answer.is_err(), refused, "{answer:?}");
            if !refused {
                eventually("the requested refresh starts", || source.reads() == 2).await;
                assert_eq!(reported(), at_open, "the requested refresh runs");
                source.open.send_replace(true);
            }
            eventually("the last refresh is reported", || reported() != at_open).await;
            assert_eq!(source.reads(), if refused { 1 } else { 2 });
        }
    }

    /// A recorded refresh starts at the next tick of the timer, and one that completes before
    /// that tick is not reported either.
    #[tokio::test]
    async fn a_refresh_that_completes_before_a_recorded_one_starts_is_not_reported() {
        let location = Arc::new(Location::default());
        let source = Source::new(false);
        let status = runtime_status::RuntimeStatus::new();
        let (table, _stop) = open_reporting(
            &location,
            &source,
            RefreshMode::Full,
            RefreshOnStartup::Auto,
            Arc::clone(&status),
        )
        .await;
        let freshness = || status.dataset_freshness(&TableReference::bare("orders"));
        let at_open = freshness().last_refresh;
        let completion = table.refresher().refresh_completion().expect("completions");
        let first = completion.next();
        table.trigger_refresh(None).await.expect("accepted");
        eventually("the first refresh starts", || source.reads() == 1).await;
        let first_due = freshness().next_refresh;

        // Without a blocking task, a paused clock advances to the next timer by itself.
        tokio::time::pause();
        let (go_on, stand_still) = std::sync::mpsc::channel::<()>();
        tokio::task::spawn_blocking(move || stand_still.recv());
        table.trigger_refresh(None).await.expect("accepted");
        while freshness().next_refresh == first_due {
            tokio::task::yield_now().await;
        }
        source.open.send_replace(true);
        assert_eq!(first.wait().await, RefreshCompletionOutcome::Answered);
        source.open.send_replace(false);
        assert_eq!(source.reads(), 1, "the requested refresh has not started");
        assert_eq!(
            freshness().last_refresh,
            at_open,
            "the requested refresh is about to replace the one that completed"
        );

        tokio::time::resume();
        drop(go_on);
        eventually("the requested refresh starts", || source.reads() == 2).await;
        assert_eq!(
            freshness().last_refresh,
            at_open,
            "the requested refresh runs"
        );
        source.open.send_replace(true);
        eventually("the requested refresh is reported", || {
            freshness().last_refresh != at_open
        })
        .await;
    }

    /// The end of a refresh can be handled after the requested one replaced it.
    #[test]
    fn a_refresh_that_completed_before_the_requested_one_is_not_reported_after_its_start() {
        let owed = owed(&Arc::default());
        let reported = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let complete = |request| {
            let reported = Arc::clone(&reported);
            owed.completed(request, move || reported.lock().push(request));
        };
        complete(1);
        owed.arrive().started(3);
        complete(2);
        complete(3);
        assert_eq!(*reported.lock(), [1, 3]);
    }

    /// Every start of an append dataset runs its configured refresh, so only a request for
    /// another refresh is recorded.
    #[tokio::test]
    async fn an_append_dataset_owes_only_what_its_start_does_not_run() {
        let location = Arc::new(Location::default());
        let source = Source::new(false);
        let (table, _stop) = open(&location, &source, RefreshMode::Append).await;
        table.trigger_refresh(None).await.expect("accepted");
        assert_eq!(location.owed(), None);
        let reload = RefreshOverrides {
            sql: None,
            mode: Some(RefreshMode::Full),
            max_jitter: None,
        };
        table.trigger_refresh(Some(reload)).await.expect("accepted");
        assert_eq!(
            location.owed().map(|owed| owed.refresh_mode),
            Some(Some(RefreshMode::Full))
        );
    }
}
