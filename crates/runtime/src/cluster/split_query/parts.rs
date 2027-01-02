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

//! What becomes of the parts of a split query, and of the servers that fail them.
//!
//! A query whose part fails or hangs runs alone instead (see
//! [`super::SplitQueryExec`]). The server at fault then gets no parts for as
//! long as the list may still hold a server that stopped, so that the next
//! queries do not fail on it too.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use arrow::error::ArrowError;
use arrow_flight::error::FlightError;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{exec_datafusion_err, internal_err};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    ReplaceChildrenOptions,
};
use futures::{FutureExt, Stream, StreamExt};
use parking_lot::Mutex;
use std::task::Poll;
use tokio::sync::{OwnedSemaphorePermit, watch};
use tokio::time::Instant;
use url::Url;

use super::{KEEP_ALIVE_INTERVAL, KEEP_ALIVE_TIMEOUT};
use crate::cluster::scheduler_registry::DEFAULT_TTL_MS;

/// How long a server gets no parts after it failed one.
const REST: Duration = Duration::from_millis(DEFAULT_TTL_MS);

/// The least time a server that returns nothing is waited for: as long as one
/// that stopped answering is.
pub(super) const PATIENCE: Duration = KEEP_ALIVE_INTERVAL.saturating_add(KEEP_ALIVE_TIMEOUT);

/// The failure of a part that another server has no place for.
pub(super) const NO_PLACE: &str =
    "This instance already runs as many queries, and parts of other instances' queries, as it may";

/// The servers that failed or refused a part lately, and until when each gets none.
#[derive(Debug, Default)]
pub(super) struct FailedServers(Mutex<HashMap<Url, Instant>>);

impl FailedServers {
    pub(super) fn contains(&self, server: &Url) -> bool {
        self.0
            .lock()
            .get(server)
            .is_some_and(|until| Instant::now() < *until)
    }

    /// Whether `server` got parts until now.
    fn rest(&self, server: &Url) -> bool {
        let now = Instant::now();
        let mut servers = self.0.lock();
        servers.retain(|_, until| now < *until);
        servers.insert(server.clone(), now + REST).is_none()
    }

    fn add(&self, server: &Url, failure: &str) {
        if self.rest(server) {
            tracing::warn!(
                "The instance at '{server}' failed its part of a query, which another instance made up for. It gets no part of a query for {} seconds: {failure}",
                REST.as_secs()
            );
        }
    }
}

/// The parts of one query: server N runs part N.
#[derive(Debug)]
pub(super) struct Parts {
    servers: Vec<Url>,
    this_server: Url,
    failed_servers: Arc<FailedServers>,
    /// How parts of other servers failed, each with its server unless that was full.
    failures: Mutex<Vec<(Option<Url>, String)>>,
    progress: watch::Sender<Progress>,
    /// The place of a query among those a full server gives away at once.
    given_away: Mutex<Option<OwnedSemaphorePermit>>,
}

#[derive(Clone, Copy, Debug)]
struct Progress {
    /// When the first part was run.
    started: Option<Instant>,
    /// When the last part to end did.
    last_end: Instant,
    /// Whether this server's part ended, or any part when this server has none.
    first_ended: bool,
}

impl Parts {
    pub(super) fn new(
        servers: Vec<Url>,
        this_server: Url,
        failed_servers: Arc<FailedServers>,
        given_away: Option<OwnedSemaphorePermit>,
    ) -> Arc<Self> {
        let now = Instant::now();
        Arc::new(Self {
            servers,
            this_server,
            failed_servers,
            failures: Mutex::default(),
            progress: watch::Sender::new(Progress {
                started: None,
                last_end: now,
                first_ended: false,
            }),
            given_away: Mutex::new(given_away),
        })
    }

    pub(super) fn servers(&self) -> &[Url] {
        &self.servers
    }

    fn ended(&self, part: usize) {
        self.progress.send_modify(|progress| {
            progress.last_end = Instant::now();
            progress.first_ended |= self.servers.get(part) == Some(&self.this_server)
                || !self.servers.contains(&self.this_server);
        });
    }

    pub(super) fn failed(&self, part: usize, error: &DataFusionError) {
        let Some(server) = self.servers.get(part) else {
            return;
        };
        if *server == self.this_server || is_of_the_query(error) {
            return;
        }
        let failure = error.to_string();
        let full = was_full(error);
        if full {
            if self.failed_servers.rest(server) {
                tracing::debug!(
                    "The instance at '{server}' is full. It gets no part of a query for {} seconds",
                    REST.as_secs()
                );
            }
        } else if is_of_the_connection(error) {
            self.failed_servers.add(server, &failure);
        }
        let at_fault = (!full).then(|| server.clone());
        self.failures.lock().push((at_fault, failure));
    }

    /// Whether the query would fail alone too: because of what it computes, or
    /// because this server has too little memory. Another server that had too
    /// little says nothing about this one.
    pub(super) fn alone_fails_too(&self, error: &DataFusionError) -> bool {
        is_of_the_query(error) || out_of_memory(error) && self.failures.lock().is_empty()
    }

    /// Gives the query's place among those given away back: this server runs it.
    pub(super) fn take_back(&self) {
        drop(self.given_away.lock().take());
    }

    /// Notes that this server ran the query alone, after `error`: whatever the
    /// parts failed of was not the query.
    pub(super) fn made_up_for(&self, error: &DataFusionError) {
        let failures = std::mem::take(&mut *self.failures.lock());
        if failures.is_empty() {
            tracing::warn!(
                "A query split over several instances failed, so this instance ran it alone: {error}"
            );
        }
        for (at_fault, failure) in failures {
            if let Some(server) = at_fault {
                self.failed_servers.add(&server, &failure);
            }
        }
    }

    /// `rows` of part `part`, or a failure once the part is overdue.
    fn watch<T>(
        self: Arc<Self>,
        part: usize,
        mut rows: impl Stream<Item = Result<T>> + Unpin,
    ) -> impl Stream<Item = Result<T>> {
        self.progress.send_modify(|progress| {
            progress.started.get_or_insert_with(Instant::now);
        });
        let mut overdue = Arc::clone(&self).overdue(part).boxed();
        futures::stream::poll_fn(move |cx| {
            let next = match rows.poll_next_unpin(cx) {
                Poll::Pending => overdue.poll_unpin(cx).map(|late| Some(Err(late))),
                ready @ Poll::Ready(_) => ready,
            };
            match &next {
                Poll::Pending => {}
                Poll::Ready(Some(Ok(_))) => {
                    overdue = Arc::clone(&self).overdue(part).boxed();
                }
                Poll::Ready(Some(Err(error))) => self.failed(part, error),
                Poll::Ready(None) => self.ended(part),
            }
            next
        })
    }

    /// The failure of a part that has returned nothing since this was called.
    /// Another server's part gets as long after this server's ended, or after the
    /// first one did when this server has none, as running the query alone may
    /// take: about what the parts that ended took, for each server. Until then
    /// nothing tells a part that hangs from a long one, unless its server stops
    /// answering, which ends the connection.
    async fn overdue(self: Arc<Self>, part: usize) -> DataFusionError {
        let since = Instant::now();
        let mut progress = self.progress.subscribe();
        loop {
            let Progress {
                started,
                last_end,
                first_ended,
            } = *progress.borrow_and_update();
            let servers = u32::try_from(self.servers.len()).unwrap_or(u32::MAX);
            let alone = last_end
                .duration_since(started.unwrap_or(last_end))
                .saturating_mul(servers)
                .max(PATIENCE);
            let late = async {
                if first_ended {
                    tokio::time::sleep_until(last_end.max(since) + alone).await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            tokio::select! {
                () = late => {
                    return exec_datafusion_err!(
                        "The instance at '{}' returned nothing for {} seconds while the query waited only for other instances",
                        self.servers.get(part).map_or("", Url::as_str),
                        alone.as_secs()
                    );
                }
                changed = progress.changed() => {
                    if changed.is_err() {
                        std::future::pending::<()>().await;
                    }
                }
            }
        }
    }
}

/// Whether the query fails like this wherever it runs.
fn is_of_the_query(error: &DataFusionError) -> bool {
    matches!(error.find_root(), DataFusionError::ArrowError(error, _) if matches!(
        **error,
        ArrowError::DivideByZero
            | ArrowError::ArithmeticOverflow(_)
            | ArrowError::CastError(_)
            | ArrowError::ParseError(_)
    ))
}

fn out_of_memory(error: &DataFusionError) -> bool {
    matches!(error.find_root(), DataFusionError::ResourcesExhausted(_))
}

/// Whether the server refused the part because of what else it ran.
fn was_full(error: &DataFusionError) -> bool {
    matches!(error.find_root(), DataFusionError::ResourcesExhausted(reason) if reason.starts_with(NO_PLACE))
}

/// Whether the server was not reached or its connection broke. What a server
/// answers arrives as the error it had there.
fn is_of_the_connection(error: &DataFusionError) -> bool {
    matches!(error.find_root(), DataFusionError::External(source)
        if source.is::<tonic::Status>() || source.is::<FlightError>())
}

/// Returns the rows of `input`, whose partition N holds those of part N, and
/// fails when a part is overdue.
#[derive(Debug)]
pub(super) struct PartsExec {
    input: Arc<dyn ExecutionPlan>,
    parts: Arc<Parts>,
}

impl PartsExec {
    pub(super) fn new(input: Arc<dyn ExecutionPlan>, parts: Arc<Parts>) -> Self {
        Self { input, parts }
    }
}

impl DisplayAs for PartsExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PartsExec")
    }
}

impl ExecutionPlan for PartsExec {
    fn name(&self) -> &'static str {
        "PartsExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (Some(input), true) = (children.pop(), children.is_empty()) else {
            return internal_err!("PartsExec takes one child");
        };
        Ok(Arc::new(Self {
            input,
            parts: Arc::clone(&self.parts),
        }))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let rows = self.input.execute(partition, context)?;
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            Arc::clone(&self.parts).watch(partition, rows),
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::stream::{BoxStream, iter, pending};

    fn server(name: &str) -> Url {
        Url::parse(&format!("https://{name}:50052")).expect("a URL")
    }

    /// The parts of a query over the servers `this`, `b` and `c`.
    fn parts(failed: &Arc<FailedServers>) -> Arc<Parts> {
        Parts::new(
            ["this", "b", "c"].map(server).to_vec(),
            server("this"),
            Arc::clone(failed),
            None,
        )
    }

    /// Rows that end after `seconds`, or never.
    fn rows(seconds: Option<u64>) -> BoxStream<'static, Result<u64>> {
        let Some(seconds) = seconds else {
            return pending().boxed();
        };
        futures::stream::once(async move {
            tokio::time::sleep(Duration::from_secs(seconds)).await;
            Ok(seconds)
        })
        .boxed()
    }

    /// When the first part failed, in seconds, or `None` when all ended.
    async fn fails_after(parts: &Arc<Parts>, ends: &[Option<u64>]) -> Option<u64> {
        let started = Instant::now();
        let mut all = futures::stream::select_all(
            ends.iter()
                .enumerate()
                .map(|(part, end)| Arc::clone(parts).watch(part, rows(*end)).boxed()),
        );
        while let Some(row) = all.next().await {
            if row.is_err() {
                return Some(started.elapsed().as_secs());
            }
        }
        None
    }

    #[tokio::test(start_paused = true)]
    async fn a_part_is_given_up_long_after_the_others_ended() {
        let failed = Arc::default();
        for (ends, fails) in [
            ([Some(1), Some(2), Some(11)], None),
            // At least as long as for a server that stopped answering.
            ([Some(1), Some(2), None], Some(12)),
            ([Some(1), None, None], Some(11)),
            ([Some(1), Some(20), Some(79)], Some(11)),
            // As long as the query may take on one server.
            ([Some(20), Some(1), Some(79)], None),
            ([Some(20), Some(1), None], Some(80)),
            // Alone it would take this server no less.
            ([Some(500), Some(1), Some(1)], None),
            ([Some(500), Some(1), None], Some(2_000)),
        ] {
            let parts = parts(&failed);
            assert_eq!(fails_after(&parts, &ends).await, fails, "{ends:?}");
            assert!(!failed.contains(&server("c")));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_part_is_given_up_long_after_the_first_when_this_server_has_none() {
        for (ends, fails) in [
            ([Some(40), Some(100)], None),
            ([Some(1), None], Some(11)),
            ([None, Some(40)], Some(120)),
            ([Some(70), Some(100)], None),
        ] {
            let others = ["b", "c"].map(server).to_vec();
            let parts = Parts::new(others, server("this"), Arc::default(), None);
            assert_eq!(fails_after(&parts, &ends).await, fails, "{ends:?}");
        }
    }

    #[tokio::test]
    async fn only_this_server_out_of_memory_ends_the_query() {
        let full = DataFusionError::ResourcesExhausted("no memory left".to_string());
        for (part, alone_fails_too) in [(0, true), (1, false)] {
            let failed: Arc<FailedServers> = Arc::default();
            let parts = parts(&failed);
            parts.failed(part, &full);
            assert_eq!(parts.alone_fails_too(&full), alone_fails_too);
            parts.made_up_for(&full);
            assert_eq!(failed.contains(&server("b")), part == 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_server_that_failed_a_part_gets_none_for_a_while() {
        let failed: Arc<FailedServers> = Arc::default();
        let excluded = || ["this", "b", "c"].map(|name| failed.contains(&server(name)));
        let refused = DataFusionError::Execution("has not loaded the dataset".to_string());
        let own = DataFusionError::from(ArrowError::DivideByZero);
        let lost = DataFusionError::External(Box::new(tonic::Status::unavailable("gone")));

        let query = parts(&failed);
        query.failed(1, &refused);
        query.failed(2, &own);
        assert_eq!(excluded(), [false; 3], "the query may be at fault");
        query.made_up_for(&refused);
        assert_eq!(excluded(), [false, true, false]);

        parts(&failed).failed(0, &lost);
        parts(&failed).failed(2, &DataFusionError::Shared(Arc::new(lost)));
        assert_eq!(excluded(), [false, true, true]);

        tokio::time::advance(REST).await;
        assert_eq!(excluded(), [false; 3]);
    }

    #[tokio::test]
    async fn a_failed_row_is_a_failed_part() {
        let failed: Arc<FailedServers> = Arc::default();
        let lost = DataFusionError::External(Box::new(tonic::Status::unavailable("gone")));
        let rows: Vec<Result<u64>> = parts(&failed)
            .watch(1, iter([Ok(1), Err(lost)]))
            .take(2)
            .collect()
            .await;
        assert!(rows[0].is_ok() && rows[1].is_err());
        assert!(failed.contains(&server("b")));
    }
}
