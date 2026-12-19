/*
Copyright 2026 The Spice.ai OSS Authors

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

use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use tokio::{sync::oneshot, task::JoinHandle};
use tokio_util::sync::CancellationToken;

/// A handle for a spawned task that allows external cancellation.
///
/// This handle supports both graceful cancellation and forced termination:
/// - If a [`CancellationToken`] is provided, it enables graceful shutdown.
/// - If the task does not exit within the specified timeout after a termination request, it is forcibly aborted.
pub struct CancellableTaskHandle {
    notify_abort_task: oneshot::Sender<()>,
    cancellation_token: Option<CancellationToken>,
    on_task_completed: oneshot::Receiver<()>,
    cancel_requested: Arc<AtomicBool>,
}

impl CancellableTaskHandle {
    pub async fn cancel(mut self, timeout: Duration) {
        self.cancel_requested.store(true, Ordering::Release);
        let Some(token) = self.cancellation_token.take() else {
            // The task does not support graceful cancellation, so we abort it.
            // The error is expected if the receiver has already been deallocated, indicating the task has completed or aborted.
            self.notify_abort_task.send(()).ok();
            return;
        };

        // Attempt to gracefully cancel the task and wait for its completion.
        token.cancel();

        tokio::select! {
            () = tokio::time::sleep(timeout) => {
                // If the task hasn't completed within the timeout, we forcefully abort it.
                self.notify_abort_task.send(()).ok();
            }
            // Wait for task completion.
            _ = self.on_task_completed => {}
        };
    }

    /// Returns true if the task has already completed, false otherwise.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        // Returns true when the corresponding receiver has been dropped, which happens when the task completes or is aborted.
        self.notify_abort_task.is_closed()
    }
}

/// Spawns a task on the current `Tokio` runtime that allows external cancellation.
///
/// Returns a future that resolves when the task completes or is canceled,
/// along with a [`CancellableTaskHandle`] for external task control.
pub fn spawn_cancellable_task<F, E, M>(
    task_cancellation: Option<CancellationToken>,
    task_fn: F,
    map_join_error: M,
) -> (impl Future<Output = Result<(), E>>, CancellableTaskHandle)
where
    F: Future<Output = Result<(), E>> + Send + 'static,
    E: Send + 'static,
    M: FnOnce(tokio::task::JoinError) -> E + Send + 'static,
{
    spawn_cancellable_task_inner(
        &tokio::runtime::Handle::current(),
        task_cancellation,
        task_fn,
        map_join_error,
        false,
    )
}

/// Spawns a task on `runtime` that allows external cancellation.
///
/// Returns a future that resolves when the task completes or is canceled,
/// along with a [`CancellableTaskHandle`] for external task control.
///
/// If `runtime` terminates while the task is still running and cancellation was not
/// requested through the returned handle, the resulting [`tokio::task::JoinError`] is
/// propagated via `map_join_error` instead of returning `Ok(())`.
pub fn spawn_cancellable_task_on<F, E, M>(
    runtime: &tokio::runtime::Handle,
    task_cancellation: Option<CancellationToken>,
    task_fn: F,
    map_join_error: M,
) -> (
    impl Future<Output = Result<(), E>> + use<F, E, M>,
    CancellableTaskHandle,
)
where
    F: Future<Output = Result<(), E>> + Send + 'static,
    E: Send + 'static,
    M: FnOnce(tokio::task::JoinError) -> E + Send + 'static,
{
    spawn_cancellable_task_inner(runtime, task_cancellation, task_fn, map_join_error, true)
}

fn spawn_cancellable_task_inner<F, E, M>(
    runtime: &tokio::runtime::Handle,
    task_cancellation: Option<CancellationToken>,
    task_fn: F,
    map_join_error: M,
    report_unexpected_cancellation: bool,
) -> (
    impl Future<Output = Result<(), E>> + use<F, E, M>,
    CancellableTaskHandle,
)
where
    F: Future<Output = Result<(), E>> + Send + 'static,
    E: Send + 'static,
    M: FnOnce(tokio::task::JoinError) -> E + Send + 'static,
{
    let (notify_abort_task, on_abort_task) = oneshot::channel();
    let (notify_task_completed, on_task_completed) = oneshot::channel();
    let cancel_requested = Arc::new(AtomicBool::new(false));
    let cancel_requested_check = Arc::clone(&cancel_requested);

    let task_handle = CancellableTaskHandle {
        notify_abort_task,
        cancellation_token: task_cancellation,
        on_task_completed,
        cancel_requested,
    };

    let handle: JoinHandle<Result<(), E>> = runtime.spawn(async move {
        tokio::select! {
            res = task_fn => {
                notify_task_completed.send(()).ok();
                res
            }
            _ = on_abort_task => {
                notify_task_completed.send(()).ok();
                // Task was cancelled through external abort. This matches the existing behavior where
                // cancellation is considered successful task completion.
                Ok(())
            }
        }
    });

    let task_future = async move {
        match handle.await {
            Ok(result) => result,
            Err(err)
                if err.is_cancelled()
                    && (!report_unexpected_cancellation
                        || cancel_requested_check.load(Ordering::Acquire)) =>
            {
                Ok(())
            }
            Err(err) => Err(map_join_error(err)),
        }
    };

    (task_future, task_handle)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Eq)]
    enum TestError {
        Expected,
        Join,
    }

    fn map_join_error(_err: tokio::task::JoinError) -> TestError {
        TestError::Join
    }

    #[tokio::test]
    async fn test_task_completes_successfully() {
        let (ran_tx, ran_rx) = oneshot::channel();
        let task_fn = async move {
            ran_tx
                .send("the task body ran")
                .expect("the test holds the receiver");
            Ok::<(), TestError>(())
        };
        let (task_future, handle) = spawn_cancellable_task(None, task_fn, map_join_error);
        assert_eq!(task_future.await, Ok(()));
        // An abort and a cancelled join also report `Ok(())`, so show the body
        // itself ran to completion.
        assert_eq!(ran_rx.await, Ok("the task body ran"));
        assert!(
            handle.is_finished(),
            "the handle reports the task as finished"
        );
    }

    #[tokio::test]
    async fn test_task_fails() {
        let task_fn = async { Err::<(), TestError>(TestError::Expected) };
        let (task_future, _handle) = spawn_cancellable_task(None, task_fn, map_join_error);
        let result = task_future.await;
        assert!(matches!(result, Err(TestError::Expected)));
    }

    #[tokio::test]
    async fn test_task_is_cancelled_gracefully() {
        let cancellation_token = CancellationToken::new();
        let task_token = cancellation_token.clone();
        let (started_tx, started_rx) = oneshot::channel();
        let (exit_tx, exit_rx) = oneshot::channel();
        let (task_future, handle) = spawn_cancellable_task(
            Some(cancellation_token),
            async move {
                started_tx
                    .send(())
                    .expect("the test awaits the start signal");
                task_token.cancelled().await;
                // Reached only through the token: an abort drops this future
                // before it gets here.
                exit_tx
                    .send("observed the cancellation")
                    .expect("the test holds the receiver");
                Ok::<(), TestError>(())
            },
            map_join_error,
        );

        started_rx.await.expect("the task starts");
        tokio::time::timeout(
            Duration::from_secs(1),
            handle.cancel(Duration::from_secs(5)),
        )
        .await
        .expect("a graceful cancel returns as soon as the task exits");

        assert_eq!(exit_rx.await, Ok("observed the cancellation"));
        assert_eq!(task_future.await, Ok(()));
    }

    #[tokio::test]
    async fn test_task_is_aborted() {
        let (started_tx, started_rx) = oneshot::channel();
        let (task_future, handle) = spawn_cancellable_task(
            None,
            async move {
                started_tx
                    .send(())
                    .expect("the test awaits the start signal");
                // Never finishes on its own: only the abort can end it.
                std::future::pending::<()>().await;
                Ok::<(), TestError>(())
            },
            map_join_error,
        );

        started_rx.await.expect("the task starts");
        // Without a token, cancel aborts at once rather than waiting.
        tokio::time::timeout(
            Duration::from_secs(1),
            handle.cancel(Duration::from_secs(5)),
        )
        .await
        .expect("cancel without a token aborts immediately");

        // The abort is reported as a successful completion.
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), task_future)
                .await
                .expect("the aborted task's future resolves"),
            Ok(())
        );
    }

    // Paused time: the grace period elapses only when nothing else can run, so
    // the force-abort fires at exactly the timeout, with no wall-clock wait.
    #[tokio::test(start_paused = true)]
    async fn test_task_can_be_force_aborted() {
        let (started_tx, started_rx) = oneshot::channel();
        let (task_future, handle) = spawn_cancellable_task(
            Some(CancellationToken::new()),
            async move {
                started_tx
                    .send(())
                    .expect("the test awaits the start signal");
                // Ignores its token: only the forced abort can end it.
                std::future::pending::<()>().await;
                Ok::<(), TestError>(())
            },
            map_join_error,
        );

        started_rx.await.expect("the task starts");
        let grace = Duration::from_millis(200);
        let cancel_started = tokio::time::Instant::now();
        handle.cancel(grace).await;
        assert_eq!(
            cancel_started.elapsed(),
            grace,
            "cancel waits out the whole grace period before aborting"
        );

        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), task_future)
                .await
                .expect("the force-aborted task's future resolves"),
            Ok(())
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_cancel_already_completed_task() {
        let (task_future, handle) = spawn_cancellable_task(
            Some(CancellationToken::new()),
            async move { Ok::<(), TestError>(()) },
            map_join_error,
        );

        assert_eq!(task_future.await, Ok(()));
        assert!(handle.is_finished(), "the task finished before the cancel");

        // The completion signal is already waiting, so cancelling spends none of
        // the 5 s grace period (paused time would otherwise jump straight to it).
        let cancel_started = tokio::time::Instant::now();
        handle.cancel(Duration::from_secs(5)).await;
        assert_eq!(cancel_started.elapsed(), Duration::ZERO);
    }

    #[tokio::test]
    async fn test_is_completed() {
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let (task_future, handle) = spawn_cancellable_task(
            None,
            async move {
                release_rx.await.expect("the test releases the task");
                Ok::<(), TestError>(())
            },
            map_join_error,
        );

        // The task starts and parks on its gate: running, not finished.
        tokio::task::yield_now().await;
        assert!(!handle.is_finished());

        release_tx.send(()).expect("the task is parked on the gate");
        assert_eq!(task_future.await, Ok(()));

        assert!(handle.is_finished());
        assert!(handle.is_finished(), "a finished task stays finished");
    }

    #[tokio::test]
    async fn test_spawn_cancellable_task_on_drops_future_on_forced_abort() {
        struct DropSignal(Option<oneshot::Sender<()>>);
        impl Drop for DropSignal {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }

        let dedicated = crate::ManagedTokioRuntime::builder()
            .with_thread_name("test-cancellable-dedicated")
            .with_worker_threads(1)
            .build()
            .expect("build dedicated runtime");

        let (started_tx, started_rx) = oneshot::channel();
        let (dropped_tx, dropped_rx) = oneshot::channel();

        let (task_future, handle) = spawn_cancellable_task_on(
            dedicated.handle(),
            Some(CancellationToken::new()),
            async move {
                let _guard = DropSignal(Some(dropped_tx));
                started_tx.send(()).expect("signal task start");
                // Ignore graceful cancellation so forced abort must drop this future.
                std::future::pending::<()>().await;
                Ok::<(), TestError>(())
            },
            map_join_error,
        );

        started_rx.await.expect("dedicated task started");
        handle.cancel(Duration::from_millis(50)).await;

        tokio::time::timeout(Duration::from_secs(1), dropped_rx)
            .await
            .expect("forced abort dropped task future promptly")
            .expect("drop signal received");

        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), task_future)
                .await
                .expect("aborted task future resolves"),
            Ok(())
        );
    }

    #[tokio::test]
    async fn test_spawn_cancellable_task_on_reports_unexpected_runtime_shutdown() {
        let dedicated = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("build external runtime");

        let (started_tx, started_rx) = oneshot::channel();
        let (task_future, _handle) = spawn_cancellable_task_on(
            dedicated.handle(),
            Some(CancellationToken::new()),
            async move {
                started_tx.send(()).expect("signal task start");
                std::future::pending::<()>().await;
                Ok::<(), TestError>(())
            },
            map_join_error,
        );

        started_rx.await.expect("task started on external runtime");
        // Drop the external runtime without calling `handle.cancel(...)`.
        tokio::task::spawn_blocking(move || dedicated.shutdown_background())
            .await
            .expect("shut down external runtime");

        let res = tokio::time::timeout(Duration::from_secs(1), task_future)
            .await
            .expect("future resolves after external runtime shuts down");
        assert_eq!(
            res,
            Err(TestError::Join),
            "unexpected external runtime termination must return Join error"
        );
    }
}
