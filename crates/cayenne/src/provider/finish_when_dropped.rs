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

//! A write that finishes once its commit may have started, even when its
//! caller is dropped.
//!
//! A client that times out drops its write at whatever `.await` the write is
//! at. Until the write hands its change to the catalog, that drops the write:
//! nothing is stored. From then on the change may commit, on its own or in
//! another write's record, so the write must also make its rows visible and
//! record their keys. Dropped in between, it would leave committed rows no
//! query and no key check sees, and the client's retry would store them again.
//!
//! [`run`] therefore runs a write in the caller's task, and moves what is left
//! of it to a task of its own only when the caller is dropped after
//! [`commit_may_start`]. The write owns its guards (the table's write lock, its
//! admission), so they are held until it ends, and the task-local scopes it
//! opened move with it. A scope the caller opened does not: a write inside a
//! deferred commit scope is not run through this, because the scope's owner
//! commits and publishes it.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use futures::future::BoxFuture;
use tokio::runtime::Handle;

tokio::task_local! {
    /// Set once the enclosing [`run`]'s write may commit.
    static COMMIT_MAY_START: Arc<CommitSignal>;
}

struct CommitSignal {
    started: AtomicBool,
    parent: Option<Arc<CommitSignal>>,
}

/// The enclosing [`run`]'s write is about to hand a change to the catalog: it
/// now finishes whether or not its caller waits. Nothing outside [`run`].
pub(crate) fn commit_may_start() {
    let _not_in_run = COMMIT_MAY_START.try_with(|signal| {
        let mut current = Some(Arc::clone(signal));
        while let Some(signal) = current {
            signal.started.store(true, Ordering::Relaxed);
            current = signal.parent.clone();
        }
    });
}

/// Run `write` in the caller's task, and to its end in a task of its own if the
/// caller is dropped after `write` called [`commit_may_start`].
///
/// Call it in the runtime the write runs in.
pub(crate) fn run<F>(write: F) -> impl Future<Output = F::Output> + Send
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let commit_may_start = Arc::new(CommitSignal {
        started: AtomicBool::new(false),
        parent: COMMIT_MAY_START.try_with(Arc::clone).ok(),
    });
    FinishWhenDropped {
        write: Some(Box::pin(
            COMMIT_MAY_START.scope(Arc::clone(&commit_may_start), write),
        )),
        commit_may_start,
        runtime: Handle::current(),
    }
}

struct FinishWhenDropped<T: Send + 'static> {
    /// `None` once the write has ended.
    write: Option<BoxFuture<'static, T>>,
    commit_may_start: Arc<CommitSignal>,
    runtime: Handle,
}

impl<T: Send + 'static> Future for FinishWhenDropped<T> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        // Out of `self` while it is polled, so a write that panics is dropped
        // here rather than polled again by the task `Drop` starts.
        let Some(mut write) = self.write.take() else {
            debug_assert!(false, "polled after the write ended");
            return Poll::Pending;
        };
        let polled = write.as_mut().poll(cx);
        if polled.is_pending() {
            self.write = Some(write);
        }
        polled
    }
}

impl<T: Send + 'static> Drop for FinishWhenDropped<T> {
    fn drop(&mut self) {
        if let Some(write) = self.write.take()
            && self.commit_may_start.started.load(Ordering::Relaxed)
        {
            self.runtime.spawn(write);
        }
    }
}
